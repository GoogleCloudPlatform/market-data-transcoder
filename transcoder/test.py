#
# Copyright 2022 Google LLC
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# pylint: disable=invalid-name

import io
import json
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from transcoder.main import main


class TestStringMethods(unittest.TestCase):
    """TestCase implementation testing string methods"""

    def test_upper(self):
        """Tests ability to uppercase string"""
        self.assertEqual('foo'.upper(), 'FOO')

    def test_isupper(self):
        """Tests uppercase-ness of string"""
        self.assertTrue('FOO'.isupper())
        self.assertFalse('Foo'.isupper())

    def test_split(self):
        """Tests strings split method and expected exception case"""
        s = 'hello world'
        self.assertEqual(s.split(), ['hello', 'world'])
        # check that s.split fails when the separator is not a string
        with self.assertRaises(TypeError):
            s.split(2)  # type: ignore


class TestSchemaOnly(unittest.TestCase):
    """Exercise schema creation through the CLI without reading any messages."""

    def test_json_schema_without_reading_source(self):
        """Neither an omitted source nor an unused path should stop schema creation."""
        for with_source in (False, True):
            with self.subTest(with_source=with_source), TemporaryDirectory() as directory:
                schema = Path(directory) / 'fix.xml'
                schema.write_text("""<fix major="4" minor="2">
                    <messages><message name="Order" msgtype="D"><field name="Symbol"/></message></messages>
                    <fields><field number="55" name="Symbol" type="STRING"/></fields>
                </fix>""", encoding='utf-8')
                args = ['txcode', '--create_schemas_only', '--factory', 'fix', '--schema_file', str(schema),
                        '--output_type', 'jsonl', '--output_path', directory]
                if with_source:
                    args.extend(['--source_file', str(Path(directory) / 'missing.txt'),
                                 '--source_file_format_type', 'line_delimited'])
                with patch.object(sys, 'argv', args), patch('signal.signal'):
                    main()
                output, = Path(directory).glob('*.schema.json')
                self.assertIn('Symbol', json.loads(output.read_text(encoding='utf-8'))['properties'])

    def test_invalid_arguments(self):
        """Check missing arguments and options that require reading messages."""
        schema_args = ['--create_schemas_only', '--factory', 'fix', '--schema_file', 'fix.xml']
        for options, expected in [
            ([], '--source_file_format_type'),
            (['--create_schemas_only', '--factory', 'fix'], '--schema_file'),
            (['--create_schemas_only', '--schema_file', 'fix.xml'], '--factory'),
            ([*schema_args, '--frame_only'], '--frame_only'),
            ([*schema_args, '--lazy_create_resources'], '--lazy_create_resources'),
        ]:
            with self.subTest(options=options), patch.object(sys, 'argv', ['txcode', *options]):
                with redirect_stderr(io.StringIO()) as errors, self.assertRaises(SystemExit) as raised:
                    main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn(expected, errors.getvalue().splitlines()[-1])


if __name__ == '__main__':
    unittest.main()
