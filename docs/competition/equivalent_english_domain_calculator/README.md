# Equivalent-English Domain Calculator

This program estimates the equivalent-English total of a hostname list using the fixed Common Crawl `CC-MAIN-2024-10` TLD-to-primary-language distribution.

## Method

For every unique, normalized, valid hostname, the program extracts the right-most top-level domain (TLD) and adds that TLD's English primary-language share:

```text
Equivalent-English total = sum over TLDs(domain count for the TLD × English share for the TLD)
```

For example, `.de`, `.nl`, and `.uk` have English weights of `0.1324`, `0.1629`, and `0.9813` in the bundled model. Therefore:

```text
hlrs.de + aaa.nl + bbb.uk
= 1 × 0.1324 + 1 × 0.1629 + 1 × 0.9813
= 1.2766 equivalent-English domains
```

The calculation is an aggregate TLD-based estimate, not direct language detection for each individual website.

## Requirements

- Python 3.10 or later
- No third-party Python packages

## Input format

The input must be a UTF-8 text file containing one hostname per line, for example:

```text
example.com
www.hlrs.de
www.aaa.nl
www.bbb.uk
```

Use hostnames only. Do not include URL schemes, paths, ports, or wildcards. Blank lines are ignored. Input is converted to lowercase and deduplicated before calculation. Invalid hostnames and TLDs absent from the model contribute zero and are reported in the output statistics.

## Run the program

Open PowerShell or Command Prompt and run:

```powershell
python "./equivalent_english_domains.py" "../merged260802-2/1998.txt"
```

To select a result directory:

```powershell
python "./equivalent_english_domains.py" "../merged260802-2/1998.txt" --output-dir "./example_results"
```

The bundled model is used automatically. A compatible model file can be selected with `--model` if needed:

```powershell
python equivalent_english_domains.py domains.txt --model q2_tld_top_langs.json
```

## Outputs

The default output directory is created beside the input file and is named `<input_stem>_equivalent_english_results`. It contains:

- `summary.json`: the equivalent-English total and validation/coverage statistics.
- `tld_breakdown.csv`: domain counts, English weights, and equivalent-English contributions by TLD.

The main totals are also printed in the terminal.

## Reproducibility notes

- Data model: Common Crawl `CC-MAIN-2024-10` TLD primary-language distribution.
- Weight used: the `eng` percentage for each TLD divided by 100.
- Counting unit: one unique normalized domain record in the supplied list.
- Invalid hostname: contribution of zero.
- Valid hostname with an unmatched TLD: contribution of zero.
- Precision: decimal arithmetic is used to preserve the published percentage precision.
