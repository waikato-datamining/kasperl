# kasperl
<img align="right" src="img/kasperl_logo.png" width="15%" alt="kasperl logo showing a pixelated Kasperl hand puppet, based on https://en.wikipedia.org/wiki/Kasperle#/media/File:Hand_Puppet.jpg"/>

[seppl](https://github.com/waikato-datamining/seppl)-based Python library with
generic plugins for pipelines and building blocks for creating command-line
tools for pipelines.


## Installation

Via PyPI:

```bash
pip install kasperl
```

The latest code straight from the repository:

```bash
pip install git+https://github.com/waikato-datamining/kasperl.git
```


## Plugins/functions

Plugins listed as `(abstract)` typically need one or more methods implemented
that return plugins of a specific type. Ones listed as `(superclass)` are 
basic ancestors for class hierarchies, implementing mixins and other 
functionality. `(mixin)` classes can be added to relevant classes.
`(function)` denotes useful functions. 

### Mixins

* kasperl.api.NameSupporter - for record classes that manage a name
* kasperl.api.SourceSupporter - for record classes that manage a source path
* kasperl.api.AnnotationHandler - for record classes that manage annotations
* kasperl.api.BytesSupporter - for record classes that can return their data as bytes

### Generators

* kasperl.api.Generator (superclass)
* kasperl.api.SingleVariableGenerator
* kasperl.generator.CSVFileGenerator
* kasperl.generator.DirectoryGenerator
* kasperl.generator.FileGenerator
* kasperl.generator.ListGenerator
* kasperl.generator.NullGenerator
* kasperl.generator.PromptGenerator
* kasperl.generator.RangeGenerator
* kasperl.generator.TextFileGenerator

### Data formatters

* kasperl.api.DataFormatter (superclass)
* kasperl.dataformatter.MetaDataFormatter
* kasperl.dataformatter.NameFormatter
* kasperl.dataformatter.SimpleStringFormatter

### Readers

* kasperl.api.Reader (superclass)
* kasperl.api.parse_reader (function)
* kasperl.api.AnnotationsOnlyReader (mixin)
* kasperl.api.add_annotations_only_reader_param (function)
* kasperl.api.MetaFileReader (abstract)
* kasperl.reader.Cron
* kasperl.reader.GetEmail
* kasperl.reader.ListFiles
* kasperl.reader.PollDir (abstract)
* kasperl.reader.ShellExec
* kasperl.reader.Start
* kasperl.reader.StorageReader
* kasperl.reader.TextFile
* kasperl.reader.WatchDir (abstract)

### Filters

* kasperl.api.parse_filter (function)
* kasperl.filter.AnnotationsFromStorage
* kasperl.filter.AnnotationsToStorage
* kasperl.filter.AttachMetaData (abstract)
* kasperl.filter.Block
* kasperl.filter.CheckDuplicateFilenames
* kasperl.filter.CopyFiles
* kasperl.filter.CountData
* kasperl.filter.DeleteStorage
* kasperl.filter.DiscardByName
* kasperl.filter.GetMetaData
* kasperl.filter.ListToSequence
* kasperl.filter.LogData
* kasperl.filter.LogVariable
* kasperl.filter.MaxRecords
* kasperl.filter.MetaData
* kasperl.filter.MetaDataFromName
* kasperl.filter.MetaDataToVariable
* kasperl.filter.MoveFiles
* kasperl.filter.PassThrough
* kasperl.filter.RandomizeRecords
* kasperl.filter.RecordWindow
* kasperl.filter.Rename (abstract)
* kasperl.filter.Sample
* kasperl.filter.SanitizeName (abstract)
* kasperl.filter.SetMetaData
* kasperl.filter.SetVariable
* kasperl.filter.Sleep
* kasperl.filter.SplitRecords
* kasperl.filter.Stop
* kasperl.filter.StorageUpdater
* kasperl.filter.SubProcess (abstract)
* kasperl.filter.Tee (abstract)
* kasperl.filter.Trigger (abstract)

### Writers

* kasperl.api.parse_writer (function)
* kasperl.api.BatchWriter (superclass)
* kasperl.api.SplittableBatchWriter (superclass)
* kasperl.api.StreamWriter (superclass)
* kasperl.api.SplittableStreamWriter (superclass)
* kasperl.api.AnnotationsOnlyWriter (mixin)
* kasperl.api.add_annotations_only_param (function)
* kasperl.writer.Console (abstract)
* kasperl.writer.DataCollector (programmatic use only)
* kasperl.writer.DeleteFiles
* kasperl.writer.MetaData (abstract)
* kasperl.writer.SendEmail (abstract)
* kasperl.writer.StorageWriter
* kasperl.writer.TextFile (abstract)

### Other

* kasperl.api.Session - session object that gets shared by the plugins, extended seppl class
* kasperl.api.strip_suffix (function)
* kasperl.api.locate_file (function)
* kasperl.api.load_function (function)
* kasperl.api.safe_deepcopy (function)
* kasperl.api.compare_values, COMPARISONS, ... - function/constants for conditional processing
* kasperl.api.make_list (function) - turns input data into an iterable list, if not already iterable
* kasperl.api.flatten_list (function) - lists with only a single element get flattened


## Tools

The `perform_XYZ` functions are usually the only ones needed for the 
command-line tools. Other methods listed provide control over specific 
parts of the tool execution and are typically used by the `perform_XYZ`
functions.

### Conversion

* kasperl.api.perform_conversion
* kasperl.api.parse_conversion_args
* kasperl.api.print_conversion_usage

### Generators

* kasperl.api.perform_generator_test
* kasperl.api.test_generator
* kasperl.api.compile_generator_vars_list

### Pipeline execution

* kasperl.api.perform_pipeline_execution
* kasperl.api.execute_pipeline
* kasperl.api.load_pipeline

### Finding files

* kasperl.api.perform_find_files
* kasperl.api.find_files_parser 
* kasperl.api.find_files


## Additional libraries

* [kasperl-plots](https://github.com/waikato-datamining/kasperl-plots)
* [kasperl-redis](https://github.com/waikato-datamining/kasperl-redis)
