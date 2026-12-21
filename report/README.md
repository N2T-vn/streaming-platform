# Specialized project report (LaTeX)

## Build

```
latexmk main.tex
```

`latexmkrc` in this folder lets latexmk run BibTeX and LuaLaTeX as many times as needed. The result is `main.pdf`.

Remove build files: `latexmk -c` (keeps the PDF) or `latexmk -C` (also deletes the PDF).

## Requirements

- A TeX distribution with `lualatex`, `bibtex` and `latexmk`: TeX Live (recommended), or MiKTeX with Perl installed
  (MiKTeX's latexmk needs Perl, e.g. Strawberry Perl). MiKTeX installs missing packages on first use.

- Times New Roman if installed; otherwise TeX Gyre Termes (included in TeX Live) is used.
- Overleaf: Menu → Settings → Compiler → LuaLaTeX.

## Layout

- `main.tex`: document order (front matter, chapters, references, appendix)
- `header.tex`: packages, page layout (Times New Roman 12 pt, margins 3/2/2/2 cm), macros, listing styles
- `cover.tex`: cover page
- `chapter/`: one file per chapter and front-matter page
- `image/`: figures
- `refs/references.bib`: bibliography (BibTeX, style `plain`)
