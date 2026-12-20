# COBOL MOVE AI-driven log analyser

Baseline for `cobol_move` work.

## Rollback point (2026-12-20)

The original copies of these files are in `rollback/2026-12-20/`:

- `functions/cobol_functions.py`
- `tests/analyze_cobol_moves.py`
- `tests/ipynb/test_cobol_move.ipynb`

`rollback/2026-12-20/MANIFEST.txt` has the SHA-256 of each file.

## Repair loop

1. Run `tests/ipynb/test_cobol_move.ipynb`.
2. Read `tests/logs/cobol_move_debug.log`.
3. Repair `functions/cobol_functions.py` from the FAIL lines.
4. Re-run the tests and confirm previously passing cases still pass.
