// Read-only classic HFS bridge. DiskArc owns filesystem parsing; Python owns
// every original byte, Range grant, cache, version check and cancellation.
using System.Text;
using System.Text.Json;
using CommonUtil;
using DiskArc;
using DiskArc.FS;
using static DiskArc.Defs;
using static DiskArc.IFileSystem;

internal static class Wire {
    internal const int MaxRead = 1024 * 1024;
    internal static JsonElement Receive() {
        string line = Console.ReadLine() ?? throw new EndOfStreamException("bridge input closed");
        if (line.Length > MaxRead * 2) throw new InvalidDataException("bridge message too large");
        return JsonDocument.Parse(line).RootElement.Clone();
    }
    internal static void Send(object value) {
        Console.WriteLine(JsonSerializer.Serialize(value));
        Console.Out.Flush();
    }
}

internal sealed class OriginalStream(long size) : Stream {
    private long position;
    private long cacheStart = -1;
    private byte[] cache = [];
    public override bool CanRead => true;
    public override bool CanSeek => true;
    public override bool CanWrite => false;
    public override long Length => size;
    public override long Position { get => position; set => Seek(value, SeekOrigin.Begin); }
    public override void Flush() { }
    public override long Seek(long offset, SeekOrigin origin) {
        long next = checked(offset + (origin == SeekOrigin.Begin ? 0 :
            origin == SeekOrigin.Current ? position : origin == SeekOrigin.End ? size :
            throw new ArgumentOutOfRangeException(nameof(origin))));
        if (next < 0) throw new IOException("negative original offset");
        return position = next;
    }
    public override int Read(byte[] buffer, int offset, int count) {
        int copied = 0;
        while (copied < count && position < size) {
            if (cacheStart < 0 || position < cacheStart || position >= cacheStart + cache.Length) {
                // Coalesce block reads without making an independent physical request.
                // The parent still applies its existing Range cache and budgets.
                cacheStart = position / 65536 * 65536;
                int amount = (int)Math.Min(65536, size - cacheStart);
                Wire.Send(new { type = "read", offset = cacheStart, length = amount });
                JsonElement response = Wire.Receive();
                if (response.TryGetProperty("error", out var error)) throw new IOException(error.GetString());
                cache = Convert.FromBase64String(response.GetProperty("data").GetString()!);
                if (cache.Length != amount) throw new EndOfStreamException("short original block");
            }
            int take = (int)Math.Min(count - copied, cacheStart + cache.Length - position);
            Buffer.BlockCopy(cache, (int)(position - cacheStart), buffer, offset + copied, take);
            position += take;
            copied += take;
        }
        return copied;
    }
    public override void SetLength(long value) => throw new NotSupportedException("read only");
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException("read only");
}

internal static class Program {
    private const string Revision = "diskarc-47f2729533f6ca0360f31cd663d646aa07338c8b-bridge-v1";
    private static IEnumerable<IFileEntry> Walk(IFileEntry root) {
        var stack = new Stack<IEnumerator<IFileEntry>>();
        var seen = new HashSet<uint>();
        stack.Push(root.GetEnumerator());
        try {
            while (stack.Count > 0) {
                var iterator = stack.Peek();
                if (!iterator.MoveNext()) { iterator.Dispose(); stack.Pop(); continue; }
                var entry = iterator.Current;
                if (!seen.Add(((HFS_FileEntry)entry).EntryCNID))
                    throw new InvalidDataException("repeated HFS catalog node");
                yield return entry;
                if (entry.IsDirectory && !entry.IsDamaged) stack.Push(entry.GetEnumerator());
            }
        } finally { foreach (var iterator in stack) iterator.Dispose(); }
    }

    private static object Info(IFileEntry entry) => new {
        cnid = ((HFS_FileEntry)entry).EntryCNID,
        path = entry.FullPathName,
        raw_name = Convert.ToBase64String(entry.RawFileName),
        file_type = entry.HFSFileType,
        creator = entry.HFSCreator,
        data_length = entry.DataLength,
        resource_length = entry.RsrcLength,
        directory = entry.IsDirectory,
        damaged = entry.IsDamaged,
        dubious = entry.IsDubious,
        created = entry.CreateWhen.ToString("O"),
        modified = entry.ModWhen.ToString("O")
    };

    public static int Main(string[] args) {
        Console.InputEncoding = Encoding.UTF8;
        Console.OutputEncoding = new UTF8Encoding(false);
        if (args.SequenceEqual(new[] { "--identity" })) {
            Wire.Send(new { protocol = "creeperman-hfs-v1", revision = Revision, read_only = true,
                runtime = Environment.Version.ToString(),
                runtime_revision = System.Reflection.CustomAttributeExtensions
                    .GetCustomAttribute<System.Reflection.AssemblyInformationalVersionAttribute>(typeof(object).Assembly)
                    ?.InformationalVersion,
                architecture = System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture.ToString() });
            return 0;
        }
        HFS? fs = null;
        IEnumerator<IFileEntry>? entries = null;
        DiskFileStream? fork = null;
        IFileEntry? current = null;
        try {
            while (true) {
                var request = Wire.Receive();
                string op = request.GetProperty("op").GetString()!;
                try {
                    object result;
                    switch (op) {
                        case "open":
                            if (fs != null) throw new InvalidOperationException("volume already open");
                            long size = request.GetProperty("size").GetInt64();
                            if (size < 128 * 1024 || size > HFS.MAX_VOL_SIZE || size % 512 != 0)
                                throw new InvalidDataException("HFS volume size outside DiskArc bounds");
                            var source = new OriginalStream(size);
                            var chunks = new GeneralChunkAccess(source, 0, (uint)(size / 512));
                            chunks.ReduceAccess();
                            var log = new SimpleMessageLog();
                            log.SetMinPriority(MessageLog.Priority.Silent);
                            fs = new HFS(chunks, new AppHook(log));
                            fs.PrepareFileAccess(false);
                            entries = Walk(fs.GetVolDirEntry()).GetEnumerator();
                            result = new { revision = Revision, read_only = fs.IsReadOnly,
                                volume_name = fs.GetVolDirEntry().FileName, dubious = fs.IsDubious };
                            break;
                        case "next":
                            if (entries == null) throw new InvalidOperationException("volume not open");
                            fork?.Dispose(); fork = null;
                            current = entries.MoveNext() ? entries.Current : null;
                            result = current == null ? new { done = true } : Info(current);
                            break;
                        case "fork":
                            if (current == null || fs == null) throw new InvalidOperationException("member not selected");
                            fork?.Dispose();
                            string part = request.GetProperty("fork").GetString()!;
                            if (part != "data" && part != "resource") throw new InvalidDataException("unknown fork");
                            fork = fs.OpenFile(current, FileAccessMode.ReadOnly,
                                part == "data" ? FilePart.DataFork : FilePart.RsrcFork);
                            result = new { length = fork.Length };
                            break;
                        case "read":
                            if (fork == null) throw new InvalidOperationException("fork not open");
                            long offset = request.GetProperty("offset").GetInt64();
                            int count = request.GetProperty("length").GetInt32();
                            if (offset < 0 || count < 0 || count > Wire.MaxRead)
                                throw new InvalidDataException("invalid fork range");
                            fork.Seek(offset, SeekOrigin.Begin);
                            byte[] buffer = new byte[count];
                            int got = 0;
                            while (got < count) {
                                int amount = fork.Read(buffer, got, count - got);
                                if (amount == 0) break;
                                got += amount;
                            }
                            result = new { data = Convert.ToBase64String(buffer, 0, got) };
                            break;
                        case "close":
                            Wire.Send(new { type = "result", result = new { closed = true } });
                            return 0;
                        default: throw new InvalidDataException("unsupported bridge operation");
                    }
                    Wire.Send(new { type = "result", result });
                } catch (Exception exc) {
                    Wire.Send(new { type = "error", error = exc.GetType().Name, detail = exc.Message });
                }
            }
        } catch (EndOfStreamException) {
            return 0;
        } finally {
            fork?.Dispose(); entries?.Dispose(); fs?.Dispose();
        }
    }
}
