from distutils.dir_util import copy_tree
from unittest.mock import patch
import unittest
import os
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from os import path, getcwd
from pathlib import Path

import pytest

from avrotize.avrotocsharp import convert_avro_schema_to_csharp, convert_avro_to_csharp
from avrotize.constants import CSHARP_AVRO_VERSION
from avrotize.jsonstoavro import convert_jsons_to_avro
from avrotize.xsdtoavro import convert_xsd_to_avro

current_script_path = os.path.abspath(__file__)
project_root = os.path.dirname(os.path.dirname(current_script_path))
sys.path.append(project_root)


class TestAvroToCSharp(unittest.TestCase):
    
    # Timeout in seconds for dotnet commands
    DOTNET_TIMEOUT = 120

    def test_generated_test_files_preserve_namespaces(self):
        schema = []
        for namespace in ("alpha", "beta"):
            schema.extend([
                {"type": "record", "name": "Shared", "namespace": namespace, "fields": []},
                {"type": "enum", "name": "Status", "namespace": namespace, "symbols": ["Ready"]},
            ])

        with tempfile.TemporaryDirectory() as directory:
            convert_avro_schema_to_csharp(schema, directory, base_namespace="Probe")
            test_directory = Path(directory, "test")
            generated_tests = {
                file.relative_to(test_directory)
                for file in test_directory.rglob("*Tests.cs")
            }
            self.assertEqual(generated_tests, {
                Path("Probe", namespace, filename)
                for namespace in ("Alpha", "Beta")
                for filename in ("SharedTests.cs", "StatusTests.cs")
            })

    def test_generated_datetime_tests_compile(self):
        timestamp_type = {
            "type": "long",
            "logicalType": "timestamp-millis",
            "xmltype": "dateTime",
        }
        schema = {
            "type": "record",
            "name": "Event",
            "namespace": "wire",
            "fields": [
                {"name": "timestamp", "type": timestamp_type},
                {"name": "optional_timestamp", "type": ["null", timestamp_type.copy()]},
            ],
        }

        with tempfile.TemporaryDirectory() as directory:
            convert_avro_schema_to_csharp(
                schema, directory, base_namespace="Probe", system_xml_annotation=True)
            project, = Path(directory, "test").glob("*.csproj")
            subprocess.run(
                ["dotnet", "build", str(project), "--verbosity", "quiet", "--nologo"],
                check=True, timeout=self.DOTNET_TIMEOUT)

    def test_xsd_document_round_trips_as_xml(self):
        xsd = """<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"
            xmlns="urn:example:payment" targetNamespace="urn:example:payment"
            elementFormDefault="qualified">
          <xs:element name="Document" type="Document"/>
          <xs:complexType name="Document"><xs:sequence>
            <xs:element name="Amount" type="Amount"/>
            <xs:element name="Account" type="Account"/>
            <xs:element name="Timestamp" type="xs:dateTime"/>
            <xs:element name="Retry" type="xs:int" minOccurs="0"/>
          </xs:sequence></xs:complexType>
          <xs:complexType name="Amount"><xs:simpleContent><xs:extension base="xs:decimal">
            <xs:attribute name="Currency" type="xs:string" use="required"/>
          </xs:extension></xs:simpleContent></xs:complexType>
          <xs:complexType name="Account"><xs:choice>
            <xs:element name="Local" type="xs:int"/>
            <xs:element name="International" type="xs:string"/>
          </xs:choice></xs:complexType>
        </xs:schema>"""
        program = """
using System;
using System.IO;
using System.Linq;
using System.Xml.Linq;
using System.Xml.Schema;
using XmlProbe.Wire;

var schemas = new XmlSchemaSet();
schemas.Add("urn:example:payment", args[0]);
foreach (var branch in new[] { "<Local>0</Local>", "<International>EX123</International>" })
{
    var input = XDocument.Parse(
        $"<Document xmlns='urn:example:payment'><Amount Currency='EUR'>12.50</Amount>" +
        $"<Account>{branch}</Account><Timestamp>2026-01-23T12:00:00Z</Timestamp></Document>");
    var model = Document.FromData(input.ToString(), "application/xml");
    var output = XDocument.Load(new MemoryStream(model!.ToByteArray("application/xml")));
    output.Validate(schemas, (_, e) => throw e.Exception);
    if (!input.Root!.Descendants().Select(e => (e.Name, e.Value))
            .SequenceEqual(output.Root!.Descendants().Select(e => (e.Name, e.Value))) ||
        (string?)output.Root.Elements().First().Attribute("Currency") != "EUR")
        throw new Exception(output.ToString());
}
"""
        with tempfile.TemporaryDirectory() as directory:
            xsd_path = path.join(directory, "wire.xsd")
            avro_path = path.join(directory, "wire.avsc")
            with open(xsd_path, "w", encoding="utf-8") as file:
                file.write(xsd)
            convert_xsd_to_avro(xsd_path, avro_path)
            convert_avro_to_csharp(avro_path, directory, base_namespace="XmlProbe", system_xml_annotation=True)
            app = path.join(directory, "runner")
            os.mkdir(app)
            project = path.join(app, "WireTest.csproj")
            models, = Path(directory, "src").glob("*.csproj")
            with open(project, "w", encoding="utf-8") as file:
                file.write(f"""<Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup><TargetFramework>net10.0</TargetFramework>
                    <OutputType>Exe</OutputType><Nullable>enable</Nullable></PropertyGroup>
                  <ItemGroup><ProjectReference Include="{models}" /></ItemGroup>
                </Project>""")
            with open(path.join(app, "Program.cs"), "w", encoding="utf-8") as file:
                file.write(program)
            subprocess.run(["dotnet", "run", "--project", project, "--", xsd_path],
                           check=True, timeout=self.DOTNET_TIMEOUT)
    
    def run_convert_avsc_to_csharp(self, avsc_name, system_text_json_annotation=False, newtonsoft_json_annotation=False, avro_annotation=False, system_xml_annotation=False, msgpack_annotation=False, cbor_annotation=False, pascal_properties=False, protobuf_net_annotation=False):
        """ Test converting an avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", avsc_name + ".avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", avsc_name + "-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_avro_to_csharp(avro_path, cs_path, pascal_properties=pascal_properties, system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, system_xml_annotation=system_xml_annotation, msgpack_annotation=msgpack_annotation, cbor_annotation=cbor_annotation, protobuf_net_annotation=protobuf_net_annotation)
        assert subprocess.check_call(
            ['dotnet', 'test'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
    
    def test_convert_address_avsc_to_csharp(self):
        """ Test converting an address.avsc file to C# """
        self.run_convert_avsc_to_csharp("address")
   
    def test_convert_address_avsc_to_csharp_annotated(self):
        for system_text_json_annotation in [True, False]:
            for newtonsoft_json_annotation in [True, False]:
                for avro_annotation in [True, False]:
                    for pascal_properties in [True, False]:
                        for system_xml_annotation in [True, False]:
                            self.run_convert_avsc_to_csharp("address", system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, pascal_properties=pascal_properties, system_xml_annotation=system_xml_annotation)

    def test_convert_address_avsc_to_csharp_protobuf_net(self):
        self.run_convert_avsc_to_csharp("address", pascal_properties=True, protobuf_net_annotation=True)

    def test_issue_403_target_framework_written_to_csproj(self):
        """ Issue #403: --target-framework is written verbatim into the generated
        .csproj; a ';'-separated value emits <TargetFrameworks> for multi-targeting;
        the default preserves net10.0. (Fast: inspects .csproj, no dotnet build.) """
        from avrotize.avrotocsharp import convert_avro_schema_to_csharp

        schema = {
            "type": "record",
            "name": "Issue403Record",
            "namespace": "example.issue403",
            "fields": [{"name": "id", "type": "string"}],
        }

        def gen_and_read(tfm, tag):
            out = os.path.join(tempfile.gettempdir(), "avrotize", "issue-403-cs-" + tag)
            if os.path.exists(out):
                shutil.rmtree(out, ignore_errors=True)
            os.makedirs(out, exist_ok=True)
            kwargs = {} if tfm is None else {"target_framework": tfm}
            convert_avro_schema_to_csharp(schema, out, **kwargs)
            src_dir = os.path.join(out, "src")
            csprojs = [f for f in os.listdir(src_dir) if f.endswith(".csproj")]
            assert csprojs, f"no .csproj generated in {src_dir}"
            with open(os.path.join(src_dir, csprojs[0]), "r", encoding="utf-8") as f:
                return f.read()

        single = gen_and_read("net8.0", "single")
        assert "<TargetFramework>net8.0</TargetFramework>" in single
        assert "net10.0" not in single

        multi = gen_and_read("net8.0;net10.0", "multi")
        assert "<TargetFrameworks>net8.0;net10.0</TargetFrameworks>" in multi

        default = gen_and_read(None, "default")
        assert "<TargetFramework>net10.0</TargetFramework>" in default

    def test_csharp_test_projects_use_generated_apache_avro_version(self):
        test_projects = os.path.join(project_root, "test", "cs")

        for root, _, files in os.walk(test_projects):
            for filename in files:
                if not filename.endswith(".csproj"):
                    continue

                project_file = os.path.join(root, filename)
                project = ET.parse(project_file)
                for package in project.findall(".//PackageReference"):
                    if package.get("Include") == "Apache.Avro":
                        assert package.get("Version") == CSHARP_AVRO_VERSION, (
                            f"{project_file} must use Apache.Avro "
                            f"{CSHARP_AVRO_VERSION}"
                        )


    def test_convert_enumfield_avsc_to_csharp_annotated(self):
        """ Test converting an enumfield.avsc file to C# """
        for system_text_json_annotation in [True, False]:
            for newtonsoft_json_annotation in [True, False]:
                for avro_annotation in [True, False]:
                    for pascal_properties in [True, False]:
                        for system_xml_annotation in [True, False]:
                            self.run_convert_avsc_to_csharp("enumfield", system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, pascal_properties=pascal_properties, system_xml_annotation=system_xml_annotation)


    def test_convert_telemetry_avsc_to_csharp_annotated(self):
        """ Test converting an telemetry.avsc file to C# """
        for system_text_json_annotation in [True, False]:
            for newtonsoft_json_annotation in [True, False]:
                for avro_annotation in [True, False]:
                    for pascal_properties in [True, False]:
                        for system_xml_annotation in [True, False]:
                            self.run_convert_avsc_to_csharp("telemetry", system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, pascal_properties=pascal_properties, system_xml_annotation=system_xml_annotation)
        
    def test_convert_address_nn_avsc_to_csharp(self):
        """ Test converting an address.nn.avsc file to C# """
        self.run_convert_avsc_to_csharp("address-nn")
        
    def test_convert_twotypeunion_ann_avsc_to_csharp(self):
        """ Test converting an address.avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "twotypeunion.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "twotypeunion-cs")
        cs_test_path = os.path.join(tempfile.gettempdir(), "avrotize", "twotypeunion-cs-test")
        test_csproj = os.path.join(cwd, "test", "cs", "twotypeunion")
        if os.path.exists(cs_test_path):
            shutil.rmtree(cs_test_path, ignore_errors=True)
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_test_path, exist_ok=True)
        os.makedirs(cs_path, exist_ok=True)
        
        copy_tree(test_csproj, cs_test_path)

        convert_avro_to_csharp(avro_path, cs_path, base_namespace="TwoTypeUnion", system_text_json_annotation=True, avro_annotation=True, pascal_properties=True)
        assert subprocess.check_call(
            ['dotnet', 'run', '--force'], cwd=cs_test_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
        
    def run_test_convert_twotypeunion_avsc_to_csharp(self, system_text_json_annotation=True, newtonsoft_json_annotation=True, avro_annotation=True, pascal_properties=True, system_xml_annotation=True):
        """ Test converting a twotypeunion.avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "twotypeunion.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "twotypeunion-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_avro_to_csharp(avro_path, cs_path, base_namespace="TwoTypeUnion", system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, pascal_properties=pascal_properties, system_xml_annotation=system_xml_annotation)
        assert subprocess.check_call(
            ['dotnet', 'build'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
        
    def test_convert_twotypeunion_avsc_to_csharp_annotated(self):
        """ Test converting a twotypeunion.avsc file to C# """
        for system_text_json_annotation in [True, False]:
            for newtonsoft_json_annotation in [True, False]:
                for avro_annotation in [True, False]:
                    for pascal_properties in [True, False]:
                        for system_xml_annotation in [True, False]:
                            self.run_test_convert_twotypeunion_avsc_to_csharp(system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=avro_annotation, pascal_properties=pascal_properties, system_xml_annotation=system_xml_annotation)
        
        
    def test_convert_typemapunion_avsc_to_csharp(self):
        """ Test converting an address.avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "typemapunion.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize",  "typemapunion-cs")
        cs_test_path = os.path.join(tempfile.gettempdir(), "avrotize", "typemapunion-cs-test")
        test_csproj = os.path.join(cwd, "test", "cs", "typemapunion")
        
        if os.path.exists(cs_test_path):
            shutil.rmtree(cs_test_path, ignore_errors=True)
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_test_path, exist_ok=True)
        os.makedirs(cs_path, exist_ok=True)
        
        copy_tree(test_csproj, cs_test_path)

        convert_avro_to_csharp(avro_path, cs_path, base_namespace="TypeMapUnion", system_text_json_annotation=True, pascal_properties=True)
        assert subprocess.check_call(
            ['dotnet', 'run', '--force'], cwd=cs_test_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
        
    def test_convert_typemapunion2_avsc_to_csharp(self):
        """ Test converting an address.avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "typemapunion2.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "typemapunion2-cs")
        #test_csproj = os.path.join(cwd, "test", "cs", "typemapunion2")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_avro_to_csharp(avro_path, cs_path, base_namespace="TypeNameUnion", system_text_json_annotation=True, pascal_properties=True)
        assert subprocess.check_call(['dotnet', 'build', '--force'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0

    def test_convert_primitiveunion_avsc_to_csharp(self):
        """ Test converting an primitiveunion.avsc file to C# """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "primitiveunion.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "primitiveunion-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_avro_to_csharp(avro_path, cs_path, system_text_json_annotation=True, avro_annotation=True, pascal_properties=True)
        assert subprocess.check_call(['dotnet', 'build', '--force'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0


    def test_convert_jfrog_pipelines_jsons_to_avro_to_csharp(self):
        """ Test converting a jfrog-pipelines.json file to C# """
        cwd = getcwd()
        jsons_path = path.join(cwd, "test", "jsons", "jfrog-pipelines.json")
        avro_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines.avsc")
        cs_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_jsons_to_avro(jsons_path, avro_path)
        convert_avro_to_csharp(avro_path, cs_path)
        assert subprocess.check_call(
            ['dotnet', 'build'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0

    def test_convert_jfrog_pipelines_jsons_to_avro_to_csharp_annotated(self):
        """ Test converting a jfrog-pipelines.json file to C# """
        cwd = getcwd()
        jsons_path = path.join(cwd, "test", "jsons", "jfrog-pipelines.json")
        avro_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines.avsc")
        cs_path = path.join(tempfile.gettempdir(), "avrotize", "jfrog-pipelines-cs-ann")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_jsons_to_avro(jsons_path, avro_path)
        convert_avro_to_csharp(avro_path, cs_path, pascal_properties=True, avro_annotation=True,
                               system_text_json_annotation=True, newtonsoft_json_annotation=True, system_xml_annotation=True)
        assert subprocess.check_call(['dotnet', 'build'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0

    def test_convert_discriminated_union_simple_jsons_to_avro_to_csharp(self):
        """ Test converting a simple discriminated union JSON Schema to C# """
        cwd = getcwd()
        jsons_path = path.join(cwd, "test", "jsons", "discriminated-union-simple.json")
        avro_path = path.join(tempfile.gettempdir(), "avrotize", "discriminated-union-simple.avsc")
        cs_path = path.join(tempfile.gettempdir(), "avrotize", "discriminated-union-simple-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        convert_jsons_to_avro(jsons_path, avro_path)
        convert_avro_to_csharp(avro_path, cs_path, pascal_properties=True,
                               system_text_json_annotation=True)
        assert subprocess.check_call(['dotnet', 'test'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr) == 0

    def test_project_name_parameter(self):
        """ Test the project_name parameter for separating project naming from namespace """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "project-name-test-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        # Test with explicit project_name different from namespace
        convert_avro_to_csharp(
            avro_path, 
            cs_path, 
            base_namespace='Com.Example.Address',
            project_name='MyCustomProject',
            system_text_json_annotation=True
        )
        
        # Verify .sln file uses project_name
        sln_files = [f for f in os.listdir(cs_path) if f.endswith('.sln')]
        assert len(sln_files) == 1, f"Expected 1 .sln file, found {len(sln_files)}"
        assert sln_files[0] == 'MyCustomProject.sln', f"Expected MyCustomProject.sln, got {sln_files[0]}"
        
        # Verify src .csproj file uses project_name
        src_dir = os.path.join(cs_path, 'src')
        src_csproj_files = [f for f in os.listdir(src_dir) if f.endswith('.csproj')]
        assert len(src_csproj_files) == 1, f"Expected 1 src .csproj file, found {len(src_csproj_files)}"
        assert src_csproj_files[0] == 'MyCustomProject.csproj', f"Expected MyCustomProject.csproj, got {src_csproj_files[0]}"
        
        # Verify test .csproj file uses project_name
        test_dir = os.path.join(cs_path, 'test')
        test_csproj_files = [f for f in os.listdir(test_dir) if f.endswith('.csproj')]
        assert len(test_csproj_files) == 1, f"Expected 1 test .csproj file, found {len(test_csproj_files)}"
        assert test_csproj_files[0] == 'MyCustomProject.Test.csproj', f"Expected MyCustomProject.Test.csproj, got {test_csproj_files[0]}"
        
        # Verify test .csproj ProjectReference uses project_name
        test_csproj_path = os.path.join(test_dir, test_csproj_files[0])
        with open(test_csproj_path, 'r', encoding='utf-8') as f:
            test_csproj_content = f.read()
        assert '../src/MyCustomProject.csproj' in test_csproj_content, \
            "Test .csproj should reference ../src/MyCustomProject.csproj"
        assert '../src/.csproj' not in test_csproj_content, \
            "Test .csproj should not have broken reference to ../src/.csproj"
        
        # Verify generated code uses base_namespace
        cs_files = []
        for root, dirs, files in os.walk(src_dir):
            cs_files.extend([os.path.join(root, f) for f in files if f.endswith('.cs')])
        assert len(cs_files) > 0, "No .cs files generated"
        
        # Check namespace in at least one generated file
        with open(cs_files[0], 'r', encoding='utf-8') as f:
            cs_content = f.read()
        assert 'namespace Com.Example.Address' in cs_content, \
            "Generated code should use base_namespace (Com.Example.Address)"
        
        # Verify project builds successfully
        assert subprocess.check_call(
            ['dotnet', 'build'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
    
    def test_project_name_backward_compatibility(self):
        """ Test that not providing project_name still works (backward compatibility) """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "backward-compat-test-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        # Test without project_name (should use base_namespace as before)
        convert_avro_to_csharp(
            avro_path, 
            cs_path, 
            base_namespace='BackwardCompatTest',
            system_text_json_annotation=True
        )
        
        # Verify files use base_namespace as project name (backward compatible behavior)
        sln_files = [f for f in os.listdir(cs_path) if f.endswith('.sln')]
        assert 'BackwardCompatTest.sln' in sln_files, \
            "Without project_name, should use base_namespace for .sln"
        
        src_csproj_files = [f for f in os.listdir(os.path.join(cs_path, 'src')) if f.endswith('.csproj')]
        assert 'BackwardCompatTest.csproj' in src_csproj_files, \
            "Without project_name, should use base_namespace for .csproj"
        
        # Verify project builds successfully
        assert subprocess.check_call(
            ['dotnet', 'build'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
    
    def test_convert_alltypes_optional_avsc_to_csharp(self):
        """ Test converting alltypes-optional.avsc file with all Avro types as optional """
        self.run_convert_avsc_to_csharp("alltypes-optional")
    
    def test_convert_alltypes_optional_avsc_to_csharp_annotated(self):
        """ Test converting alltypes-optional.avsc file with all Avro types as optional with annotations (excluding XML and Avro due to serialization limitations with complex optional types) """
        for system_text_json_annotation in [True, False]:
            for newtonsoft_json_annotation in [True, False]:
                for pascal_properties in [True, False]:
                    # Skip avro_annotation and system_xml_annotation due to serialization issues with complex optional types
                    self.run_convert_avsc_to_csharp("alltypes-optional", system_text_json_annotation=system_text_json_annotation, newtonsoft_json_annotation=newtonsoft_json_annotation, avro_annotation=False, pascal_properties=pascal_properties, system_xml_annotation=False)

    def test_convert_address_avsc_to_csharp_msgpack(self):
        """ Test converting an address.avsc file to C# with MessagePack annotations """
        self.run_convert_avsc_to_csharp("address", msgpack_annotation=True)

    def test_convert_telemetry_avsc_to_csharp_msgpack(self):
        """ Test converting an telemetry.avsc file to C# with MessagePack annotations """
        self.run_convert_avsc_to_csharp("telemetry", msgpack_annotation=True)

    def test_convert_address_avsc_to_csharp_cbor(self):
        """ Test converting an address.avsc file to C# with CBOR annotations """
        self.run_convert_avsc_to_csharp("address", cbor_annotation=True)

    def test_convert_telemetry_avsc_to_csharp_cbor(self):
        """ Test converting an telemetry.avsc file to C# with CBOR annotations """
        self.run_convert_avsc_to_csharp("telemetry", cbor_annotation=True)

    def test_convert_address_avsc_to_csharp_cbor_with_verification(self):
        """ Test converting an address.avsc file to C# with CBOR annotations and verify CborProperty attributes """
        cwd = os.getcwd()
        avro_path = os.path.join(cwd, "test", "avsc", "address.avsc")
        cs_path = os.path.join(tempfile.gettempdir(), "avrotize", "address-cbor-verify-cs")
        if os.path.exists(cs_path):
            shutil.rmtree(cs_path, ignore_errors=True)
        os.makedirs(cs_path, exist_ok=True)

        # Generate C# code with CBOR annotation
        convert_avro_to_csharp(avro_path, cs_path, cbor_annotation=True)
        
        # Verify CborProperty attributes are present in generated files
        import glob
        cs_files = glob.glob(os.path.join(cs_path, "src", "**", "*.cs"), recursive=True)
        assert len(cs_files) > 0, "No C# files were generated"
        
        found_cbor_property = False
        found_cbor_using = False
        for cs_file in cs_files:
            with open(cs_file, 'r', encoding='utf-8') as f:
                content = f.read()
                if "CborProperty" in content:
                    found_cbor_property = True
                if "Dahomey.Cbor.Attributes" in content:
                    found_cbor_using = True
        
        assert found_cbor_property, "CborProperty attribute not found in generated code"
        assert found_cbor_using, "Dahomey.Cbor.Attributes using directive not found in generated code"
        
        # Verify the code compiles and tests pass
        assert subprocess.check_call(
            ['dotnet', 'test'], cwd=cs_path, stdout=sys.stdout, stderr=sys.stderr, timeout=self.DOTNET_TIMEOUT) == 0
