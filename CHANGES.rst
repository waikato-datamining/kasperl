Changelog
=========

0.0.4 (2026-12-17)
------------------

- the `set-variable` filter now offers the additional variables `{CURRENT_NAMEEXT}`, `{CURRENT_NAMENOEXT}`,
  and `{CURRENT_EXT}` if the current item passing through implements `kasperl.api.NameSupporter`
- fixed handling of logger instance in `_find` method
- `_find` method no longer adds directories to the list of files in recursive mode
- `max-record` now has a `--stop_execution` option that flags the session as stopped once the maximum has been reached
- `console` and `to-text-file` now allow outputting a header string before the first item is being output
- added the `annotations-to-metadata` filter for storing the annotations in the item's meta-data (may only be useful for some data types)
- the `rename` filter can make use of meta-data values as well using the special `{meta:METADATAKEY}` placeholder format
- fixed matching of regexps in `discard-by-name` filter, extended logging to output which are kept
- the filters `block`, `sub-process`, `tee`, `trigger` and `stop` now can use a value generated with
  the specified data-formatter instead of a meta-data value
- added generic data-formatters: `df-name`, `df-meta-data`
- fixed handling of batch writers in the `tee` filter
- the `split-records` filter can operate in batch mode now as well, which is better suited for splitting small sets
- added `data-collector` writer to be used for collecting data programmatically when executing a pipeline,
  should not be listed by derived frameworks
- requiring seppl>=0.3.2 now


0.0.3 (2026-05-05)
------------------

- the `load_pipeline` method now automatically expands environment variables (`$name` or `${name}`, under Windows
  also `%name%`) to have the same flexibility as when explicitly specifying the command-line arguments


0.0.2 (2026-04-22)
------------------

- the `locate_file` method now supports looking for files with different image/annotation prefixes
- added `croniter` dependency
- added the `cron` dummy reader which outputs a string according to the provided execution expression
  (e.g., *every 10 seconds* or *every 5 minutes on workdays*)
- `load_pipeline` removes comments now
- added the `log-data` filter for logging information about the data passing through
- the `set-metadata` filter now expands placeholders in the value if of type 'string'
- the `rename` filter now allows applying regexp/group expansion to the name
- added the `count-data` filter for counting data items
- added `BytesSupporter` mixin
- added the `shell-exec` reader for executing arbitrary external commands
- added the `get-metadata` filter to extract field values from the meta-data
- added the `sleep` filter for waiting specified number of seconds before forwarding data
- added `--log_execution_time` flag to `sub-process`, `tee`, `trigger`
- `parse_conversion_args` and `perform_pipeline_execution` now support default placeholders HOME/CWD/TMP
- generators `csv-file`, `dirs`, `files` and `text-file` now support placeholders in their paths
- added `log-placeholder` filter, which can be used for logging placeholder values
- added `sanitize-name` filter, for removing unwanted characters from file names
- added more logging info to `to-text-file` writer
- using `seppl.variables` now
- requiring seppl>=0.3.1 now


0.0.1 (2025-10-31)
------------------

- initial release

