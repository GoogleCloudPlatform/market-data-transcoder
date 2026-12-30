# SPDX-License-Identifier: Apache-2.0

"""Regression tests for FIX repeating groups in Avro output."""

import io
import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import fastavro

from transcoder.main import main
from transcoder.message.MessageUtil import get_message_parser
from transcoder.output.avro import AvroOutputManager


class TestAvroGroups(unittest.TestCase):
    """A group can have different fields at different levels of one message."""

    message = b'35=d|1234=1|1093=A|555=1|600=XYZ|1234=1|1231=42|'.replace(b'|', b'\x01')

    @staticmethod
    def _write_schema(path):
        schema_file = Path(path) / 'fix.xml'
        schema_file.write_text("""<fix major="5" minor="0">
            <header><field name="MsgType"/></header>
            <messages><message name="SecurityDefinition" msgtype="d">
                <group name="NoLotTypeRules"><field name="LotType"/></group>
                <group name="NoLegs">
                    <field name="LegSymbol"/>
                    <group name="NoLotTypeRules"><field name="MinLotSize"/></group>
                </group>
            </message></messages>
            <fields>
                <field number="35" name="MsgType" type="STRING"/>
                <field number="1234" name="NoLotTypeRules" type="NUMINGROUP"/>
                <field number="1093" name="LotType" type="STRING"/>
                <field number="555" name="NoLegs" type="NUMINGROUP"/>
                <field number="600" name="LegSymbol" type="STRING"/>
                <field number="1231" name="MinLotSize" type="INT"/>
            </fields>
        </fix>""", encoding='utf-8')
        return str(schema_file)

    def test_nested_group_stays_on_its_leg(self):
        """Store each nested group on its parent record."""
        with TemporaryDirectory() as directory:
            parser = get_message_parser('fix', self._write_schema(directory))
            message = parser.process_message(self.message)
            self.assertEqual(message.dictionary['NoLegs'],
                             [{'LegSymbol': 'XYZ', 'NoLotTypeRules': [{'MinLotSize': 42}]}])

    def test_repeated_group_round_trip(self):
        """Both Avro writers must preserve the two definitions of NoLotTypeRules."""
        record = {'MsgType': 'd', 'NoLotTypeRules': [{'LotType': 'A'}],
                  'NoLegs': [{'LegSymbol': 'XYZ', 'NoLotTypeRules': [{'MinLotSize': 42}]}]}
        for writer in ('avro', 'fastavro'):
            with self.subTest(writer=writer), TemporaryDirectory() as directory:
                source = Path(directory) / 'example.txt'
                source.write_bytes(self.message + b'\n')
                args = ['txcode', '--factory', 'fix', '--schema_file', self._write_schema(directory),
                        '--source_file', str(source), '--source_file_format_type', 'line_delimited',
                        '--output_type', writer, '--output_path', directory, '--lazy_create_resources',
                        '--error_output_path', directory]
                with patch.multiple(sys, argv=args, stdin=io.StringIO()), patch('signal.signal'):
                    main()
                with (Path(directory) / 'example-SecurityDefinition.avro').open('rb') as data:
                    self.assertEqual(list(fastavro.reader(data)), [record])

    def test_unique_record_names_keep_existing_schema(self):
        """Pub/Sub compares schema definitions as JSON strings."""
        with TemporaryDirectory() as directory:
            schema = get_message_parser('fix', self._write_schema(directory)).process_schema()[0]
            schema.fields.pop()
            output = AvroOutputManager('test', directory)
            output.add_schema(schema)
            output.wait_for_completion()
            expected = {'type': 'record', 'namespace': 'sbeMessage', 'name': schema.name,
                        'fields': [field.create_avro_field() for field in schema.fields]}
            actual = (Path(directory) / 'test-SecurityDefinition.avsc').read_text(encoding='utf-8')
            self.assertEqual(actual, json.dumps(expected))
