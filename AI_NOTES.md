# AI notes

> Lines marked TODO must be written by me after doing the work. Delete this line when done.

## 1. Tools and split of work
- Claude (claude.ai chat with a code sandbox) read the assignment and wrote the code, tests,
  README and CLAUDE.md, and ran the tests on hand-made data.

## 2. Most useful prompts
1. "provide the expected output files and everything to submit it for assessment. Also, keep
   things for windows and not vm" (with the assignment PDF). It gave the full specification and
   the target system. It was weak on method: it did not ask for data exploration first.

## 3. Where the AI was wrong or weak
- Its first code used `ORDER BY ALL` inside a window function, which DuckDB rejects. 10 of 11
  tests failed on the first run.
- Its first version would have failed the March run on any trip stamped in the skipped
  daylight-saving hour. It found this on review and added a quarantine reason and a test.
- It could not reach the data hosts, so rules such as refund matching were designed without
  exploring the real files.

