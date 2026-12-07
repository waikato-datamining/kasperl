import abc
import argparse
import logging
from time import time
from typing import List, Dict

from wai.logging import LOGGING_WARNING, LOGGING_INFO

from kasperl.api import make_list, compare_values, \
    COMPARISONS_EXT, COMPARISON_EQUAL, COMPARISON_CONTAINS, COMPARISON_MATCHES, COMPARISON_EXT_HELP, \
    PIPELINE_FORMATS, PIPELINE_FORMAT_CMDLINE, load_pipeline, DataFormatter, NameSupporter
from seppl import split_args, Plugin, AnyData, Initializable, MetaDataHandler, init_initializable
from seppl.io import Writer, BatchWriter, StreamWriter, BatchFilter, MultiFilter


class Tee(BatchFilter, abc.ABC):
    """
    Forwards the data coming through to the sub-flow.
    """

    def __init__(self, sub_flow: str = None, sub_flow_format: str = None,
                 field: str = None, data_formatter: str = None, comparison: str = COMPARISON_EQUAL, value=None,
                 log_execution_time: bool = None,
                 logger_name: str = None, logging_level: str = LOGGING_WARNING):
        """
        Initializes the filter.

        :param sub_flow: the command-line/pipeline file with the filter(s)/writer to execute
        :type sub_flow: str
        :param sub_flow_format: the format the sub_flow is in
        :type sub_flow_format: str
        :param field: the name of the meta-data field to perform the comparison on
        :type field: str
        :param data_formatter: the data formatter to apply to the data instead of using the meta-data field (plugin name + options)
        :type data_formatter: str
        :param comparison: the comparison to perform
        :type comparison: str
        :param value: the value to compare with
        :param log_execution_time: whether to log how long it takes to execute the sub-flow
        :type log_execution_time: bool
        :param logger_name: the name to use for the logger
        :type logger_name: str
        :param logging_level: the logging level to use
        :type logging_level: str
        """
        super().__init__(logger_name=logger_name, logging_level=logging_level)
        self.sub_flow = sub_flow
        self.sub_flow_format = sub_flow_format
        self.field = field
        self.data_formatter = data_formatter
        self.comparison = comparison
        self.value = value
        self.log_execution_time = log_execution_time
        self._sub_flow = None
        self._filter = None
        self._writer = None
        self._data_buffer = None
        self._data_formatter = None

    def name(self) -> str:
        """
        Returns the name of the handler, used as sub-command.

        :return: the name
        :rtype: str
        """
        return "tee"

    def description(self) -> str:
        """
        Returns a description of the handler.

        :return: the description
        :rtype: str
        """
        return "Forwards the data passing through to the filter/writer defined as its sub-flow. " \
               "When supplying a meta-data field and a value, this can be turned into a conditional forwarding. " \
               "Performs the following comparison: METADATA_VALUE/DATA_VALUE COMPARISON VALUE."

    def accepts(self) -> List:
        """
        Returns the list of classes that are accepted.

        :return: the list of classes
        :rtype: list
        """
        return [AnyData]

    def generates(self) -> List:
        """
        Returns the list of classes that get produced.

        :return: the list of classes
        :rtype: list
        """
        return [AnyData]

    def _create_argparser(self) -> argparse.ArgumentParser:
        """
        Creates an argument parser. Derived classes need to fill in the options.

        :return: the parser
        :rtype: argparse.ArgumentParser
        """
        parser = super()._create_argparser()
        parser.add_argument("-f", "--sub_flow", type=str, default=None, help="The subflow to execute (filter(s)/writer).")
        parser.add_argument("-F", "--sub_flow_format", choices=PIPELINE_FORMATS, default=PIPELINE_FORMAT_CMDLINE, help="The format of the pipeline.")
        parser.add_argument("--field", type=str, help="The meta-data field to use in the comparison", default=None, required=False)
        parser.add_argument("--data_formatter", type=str, metavar="CMDLINE", help="The data formatter to apply to the data passing through for obtaining the value instead of the one from the meta-data (plugin name and options).", required=False, default=None)
        parser.add_argument("--comparison", choices=COMPARISONS_EXT, default=COMPARISON_EQUAL, help="How to compare the value with the meta-data/data-formatter value; " + COMPARISON_EXT_HELP
                            + "; in case of '" + COMPARISON_CONTAINS + "' and '" + COMPARISON_MATCHES + "' the supplied value represents the substring to find/regexp to search with", required=False)
        parser.add_argument("--value", type=str, help="The user-supplied value to use in the comparison", default=None, required=False)
        parser.add_argument("--log_execution_time", action="store_true", help="Whether to log the time it takes to execute the sub-flow. Requires the " + LOGGING_INFO + " level to be set.", required=False)
        return parser

    @abc.abstractmethod
    def _available_data_formatters(self) -> Dict[str, Plugin]:
        """
        Returns the available data formatter plugins.

        :return: the plugins (name -> plugin)
        :rtype: dict
        """
        raise NotImplementedError()

    @abc.abstractmethod
    def _available_filters(self) -> Dict[str, Plugin]:
        """
        Returns the available filters from the registry.

        :return: the filters
        :rtype: dict
        """
        raise NotImplementedError()

    @abc.abstractmethod
    def _available_writers(self) -> Dict[str, Plugin]:
        """
        Returns the available writers from the registry.

        :return: the writers
        :rtype: dict
        """
        raise NotImplementedError()

    def _parse_sub_flow(self) -> List[Plugin]:
        """
        Parses the command-line and returns the list of plugins it represents.
        Raises an exception in case of an invalid sub-flow.
        
        :return: the list of plugins
        :rtype: list
        """
        from seppl import args_to_objects

        # split command-line into valid plugin subsets
        valid = dict()
        valid.update(self._available_filters())
        valid.update(self._available_writers())
        pipeline = load_pipeline(self.sub_flow, self.sub_flow_format, logger=self.logger())
        args = split_args(pipeline, list(valid.keys()))
        return args_to_objects(args, valid, allow_global_options=False)

    def _apply_args(self, ns: argparse.Namespace):
        """
        Initializes the object with the arguments of the parsed namespace.

        :param ns: the parsed arguments
        :type ns: argparse.Namespace
        """
        super()._apply_args(ns)
        self.sub_flow = ns.sub_flow
        self.sub_flow_format = ns.sub_flow_format
        self.field = ns.field
        self.data_formatter = ns.data_formatter
        self.comparison = ns.comparison
        self.value = ns.value
        self.log_execution_time = ns.log_execution_time

    def initialize(self):
        """
        Initializes the processing, e.g., for opening files or databases.
        """
        super().initialize()

        if self.sub_flow is None:
            self._sub_flow = []
        else:
            self._sub_flow = self._parse_sub_flow()

        if len(self._sub_flow) > 0:
            self._filter = None
            self._writer = None
            filters = []
            for plugin in self._sub_flow:
                if isinstance(plugin, BatchFilter):
                    filters.append(plugin)
                elif isinstance(plugin, Writer):
                    self._writer = plugin
                    # no more plugins allowed beyond writer
                    break
            if len(filters) == 1:
                self._filter = filters[0]
            elif len(filters) > 1:
                self._filter = MultiFilter(filters=filters)
            if (self._writer is not None) and isinstance(self._writer, BatchWriter):
                self._data_buffer = []

        if self._filter is not None:
            self._filter.session = self.session
            if isinstance(self._filter, Initializable):
                init_initializable(self._filter, "filter")
        if self._writer is not None:
            self._writer.session = self.session
            if isinstance(self._writer, Initializable):
                init_initializable(self._writer, "writer")

        if (self.field is not None) and (self.data_formatter is not None):
            raise Exception("Meta-data field and data-formatter cannot be specified at the same time!")
        if ((self.field is not None) or (self.data_formatter is not None)) and (self.value is None):
            raise Exception("No value provided to compare with!")
        if (self.field is None) and (self.data_formatter is None) and (self.value is not None):
            raise Exception("Value provided but neither meta-data field nor data-formatter!")
        if (self.data_formatter is not None) and (self._data_formatter is None):
            self._data_formatter = DataFormatter.parse_dataformatter(self.data_formatter, self._available_data_formatters())

        if self.log_execution_time is None:
            self.log_execution_time = False

    def _do_process(self, data):
        """
        Processes the data record(s).

        :param data: the record(s) to process
        :return: the potentially updated record(s)
        """
        time_start = time()
        for item in make_list(data):
            # evaluate expression?
            v1 = None
            v2 = self.value
            if self.field is not None:
                meta = None
                if isinstance(item, MetaDataHandler):
                    if item.has_metadata():
                        meta = item.get_metadata()
                if (meta is not None) and (self.field in meta):
                    v1 = meta[self.field]
            elif self._data_formatter is not None:
                v1 = self._data_formatter.format_data(item)

            if v1 is not None:
                comp_result = compare_values(v1, self.comparison, v2)
                if self.logger().isEnabledFor(logging.DEBUG):
                    comp = str(v1) + " " + self.comparison + " " + str(v2) + " = " + str(comp_result)
                    if self.field is not None:
                        self.logger().debug("Field '%s': '%s'" % (self.field, comp))
                    else:
                        self.logger().debug("Data formatter: '%s'" % comp)
                if comp_result:
                    if isinstance(item, NameSupporter):
                        self.logger().info("Teeing off: %s" % item.get_name())
                    else:
                        self.logger().info("Teeing off")
                    continue
                if not comp_result:
                    continue

            # filter data
            if self._filter is not None:
                item = self._filter.process(item)

            # write data
            if (item is not None) and (self._writer is not None):
                if isinstance(self._writer, BatchWriter):
                    self._data_buffer.extend(make_list(item))
                elif isinstance(self._writer, StreamWriter):
                    self._writer.write_stream(item)
                else:
                    raise Exception("Unhandled type of writer: %s" % str(type(self._writer)))

        # output execution time?
        time_end = time()
        if self.log_execution_time:
            self.logger().debug("Execution time: %f" % (time_end - time_start))

        return data

    def finalize(self):
        """
        Finishes the processing, e.g., for closing files or databases.
        """
        super().finalize()

        # flush batch buffer
        if (self._data_buffer is not None) and isinstance(self._writer, BatchWriter):
            self.logger().info("Flushing data buffer...")
            self._writer.write_batch(self._data_buffer)
            self._data_buffer = None

        # finalize sub-flow
        if (self._filter is not None) and isinstance(self._filter, Initializable):
            self._filter.finalize()
        if (self._writer is not None) and isinstance(self._writer, Initializable):
            self._writer.finalize()
