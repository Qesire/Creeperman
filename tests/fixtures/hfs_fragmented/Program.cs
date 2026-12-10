// Fixture generation only. The runtime bridge never formats or writes media.
// Interleave fork growth to exercise the HFS extents overflow B-tree.
using System.Text;
using CommonUtil;
using DiskArc;
using DiskArc.FS;
using static DiskArc.Defs;
using static DiskArc.IFileSystem;

var raw = new byte[800 * 1024];
using var memory = new MemoryStream(raw);
var chunks = new GeneralChunkAccess(memory, 0, 1600);
var log = new SimpleMessageLog();
log.SetMinPriority(MessageLog.Priority.Silent);
using (var fs = new HFS(chunks, new AppHook(log))) {
    fs.Format("Synthetic Fragments", 0, false);
    fs.PrepareFileAccess(false);
    var root = fs.GetVolDirEntry();
    var target = fs.CreateFile(root, "Fragmented", CreateMode.File);
    var blocker = fs.CreateFile(root, "Blocker", CreateMode.File);
    target.HFSFileType = 0x54455854; target.HFSCreator = 0x74747874;
    blocker.HFSFileType = 0x42494e41;
    using (var data = fs.OpenFile(target, FileAccessMode.ReadWrite, FilePart.DataFork))
    using (var resource = fs.OpenFile(target, FileAccessMode.ReadWrite, FilePart.RsrcFork))
    using (var filler = fs.OpenFile(blocker, FileAccessMode.ReadWrite, FilePart.DataFork)) {
        for (int index = 0; index < 64; index++) {
            var text = Encoding.ASCII.GetBytes($"chunk-{index:D2} https://fragment-{index:D2}.example.org/\r".PadRight(2048, ' '));
            data.Write(text);
            resource.Write(Enumerable.Repeat((byte)index, 2048).ToArray());
            filler.Write(Enumerable.Repeat((byte)0xaa, 2048).ToArray());
        }
    }
    var stamp = new DateTime(1998, 7, 1, 0, 0, 0);
    foreach (var entry in new[] { root, target, blocker }) {
        entry.CreateWhen = stamp; entry.ModWhen = stamp; entry.SaveChanges();
    }
}
File.WriteAllBytes(args[0], raw);
