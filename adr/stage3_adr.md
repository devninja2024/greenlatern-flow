# Architecture Decision Record: Stage 3 Streaming Extension

**File:** `adr/stage3_adr.md`
**Author:** [Elias Moselakgomo]
**Date:** 2026-05-02
**Status:** Final

## Decision 1: How did your existing Stage 1 architecture facilitate or hinder the streaming extension?

**Minimum: approximately 100 words of specific reasoning about your own pipeline.**

The setup used in pipeline_config.yaml and ingest.py made it easy to add new streaming paths without having to mess with the core code. I always prefer a config-driven approach like this because it’s much more sustainable; it keeps things flexible and saves you from a lot of maintenance headaches down the road. Since the streaming module reads these paths just like the batch modules do, there was no need to hardcode anything. Choosing delta-rs instead of PySpark's Delta writer was the real game-changer for getting Stage 3 working. Because delta-rs is built on Python and Rust, it doesn't need a heavy SparkSession or a JVM to run. This was a lifesaver given the tight 2 GB memory limit, as it let stream_ingest.py handle data merges directly in the polling loop. If I had stuck with PySpark, trying to run a polling loop and Spark at the same time would have crashed the system. Finally, because the project was already split into clear modules like ingest.py and transform.py, adding real-time streaming was a breeze. I just created stream_ingest.py as a new module and plugged it into the end of run_all.py. This meant the original batch pipeline stayed exactly as it was, and the streaming part just kicked in right after without any messy structural changes.

What made Stage 3 harder:

The shared write_delta() function in db.py was built for batch processing, not for the incremental "upsert" logic needed for streaming. Because of this, stream_ingest.py had to use a custom workaround involving DuckDB and PyArrow to handle merges. I always prioritize a config-driven setup because it’s more sustainable, but here, the mismatch forced me to create a second code path. This is a bit of a maintenance risk: if I ever update the main batch write logic, the streaming side won't catch those changes, and the two could start acting differently.

I also ran into some technical debt with how file paths were handled. While most things are in the config file, the _TEMP_DEDUPED path was hardcoded directly into transform.py. This is exactly why I prefer keeping everything in the config; when a path is buried in the code, it’s invisible to anyone else and impossible to change without editing the script itself. I did the right thing by putting the new streaming paths in the config, but that one hardcoded string was a good reminder of why I need to be strict about that rule.

Code survival rate:

 About 60% of the code from the first two stages stayed exactly the same. The streaming part is mostly contained in the new stream_ingest.py script. The only other changes were adding one function call to the main runner and a small update to the data quality report. I didn't have to touch any of the existing batch logic to get streaming to work, which shows the rest of the setup was pretty solid.
---

## Decision 2: What design decisions in Stage 1 would you change in hindsight?

Looking back, I definitely would’ve designed the write_delta() function to handle more than just batch uploads. I should have included an optional setting for "merge keys" from the start. If that were there, the streaming module could have just reused the same tool to update rows instead of me having to write 80 lines of custom logic to handle merges manually. It’s a lot of extra code that could’ve been a simple five-line call.

I also really regret hardcoding that _TEMP_DEDUPED path. I’m a big believer in config-driven setups because they’re more sustainable, and this is the only path in the whole project that isn't in the config file. If I had put it in pipeline_config.yaml, it would be way easier to swap out for local testing without having to dig through the code to change it.

Finally, I should have set up run_all.py to handle different "modes." Right now, it just tries to run everything at once. Adding a simple flag—like --mode batch or --mode stream—would have made it much easier to test specific parts of the pipeline and would be way more practical for a real-world production environment.

## Decision 3: How would I approach this differently if Stage 3 had been visible from Day 1?

If I had known the full plan from Day 1, I would have built a shared "Source Reader" tool. Right now, the batch and streaming parts have their own separate ways of reading files, even though they’re doing the exact same thing. Having one shared function to turn JSON data into a table would have cut out a lot of repetitive work.

I also would have been more careful with state management, specifically for account balances. The current way relies on the batch data being finished before the stream starts; if they ever ran at the same time, the math could end up totally wrong. I would’ve built in a "checkpoint" to make sure the batch part was 100% done before the stream kicked off to keep the data safe.

For the output folders, I would have preferred one big "Gold" folder with subfolders for batch and stream. The current setup keeps them totally separate, which makes joining that data later a bit more of a chore. I kept it configurable to meet the project requirements, but a unified root is definitely cleaner.

Lastly, I would have pulled the Data Quality (DQ) logic out into its own module. Right now, things like fixing currency formats or parsing dates are duplicated in two different places. Having a single dq.py library that both the batch and stream parts could use would have been much cleaner, more sustainable, and way easier to test.
