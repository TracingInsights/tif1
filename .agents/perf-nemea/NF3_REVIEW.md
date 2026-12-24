# Review of NF3 (24 December 2026, 10:18 IST)

**Ready.** Verdict REJECT is supported by the numbers. Nothing in `src/` to merge.

## Must fix

Nothing.

## Optional

1. `NF3_optional.patch`, test `test_string_column_does_not_use_the_default_pool`: it compares
   `bytes_allocated()` before and after the call. A temporary buffer from the default pool that is freed before
   the return is not seen, for example the null mask of `indices` without `memory_pool=`. Before the patch is
   taken, compare `total_bytes_allocated()` if this pyarrow has it, or run it in a fresh process and compare
   `max_memory()` as NF1's child test does.
2. Same patch, docstring of `_decode_str`: "~41 ms, ~14 ms" is the not interleaved laptop probe. The report
   says that the whole call is not clearly faster. The docstring should not read as a proven gain.
3. NF5 has the same idea in `pandas_blocks._str_array`. If the patch is ever taken, `_decode_str` can call that
   function, so that the string column is built in one place.

## Checked and fine

- `src/` equals the control but for the given `_HUGE_PAGE_ROWS` line. The patch applies to the tree.
- The patched `_decode_str` against the control on the sandbox: labels with non-ASCII text, missing codes, all
  missing, no labels, no rows. Same class, dtype, Arrow type, chunk count, null count, values, and a copy can be
  written without changing the original.
- The parts of the table add up (56.0 of 56.9 ms). The A/A arm won 13 of 20, so 10 of 20 is noise, as the
  report says.
- Not checked: the patch on Windows, macOS and musl, where the system allocator can be slower than mimalloc.
  The report does not claim anything about them.
