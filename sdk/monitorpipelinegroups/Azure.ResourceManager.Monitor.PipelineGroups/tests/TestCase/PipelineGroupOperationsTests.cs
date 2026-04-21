// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

using System.Threading.Tasks;
using Azure.Core;
using Azure.Core.TestFramework;
using Azure.ResourceManager.Monitor.PipelineGroups.Models;
using Azure.ResourceManager.Resources;
using Azure.ResourceManager.Resources.Models;
using NUnit.Framework;

namespace Azure.ResourceManager.Monitor.PipelineGroups.Tests
{
    public class PipelineGroupOperationsTests : MonitorManagementTestBase
    {
        public PipelineGroupOperationsTests(bool isAsync)
            : base(isAsync)
        {
        }

        private async Task<PipelineGroupResource> CreatePipelineGroupAsync(ResourceGroupResource resourceGroup, string pipelineGroupName)
        {
            var extendedLocation = new ExtendedLocation()
            {
                ExtendedLocationType = "CustomLocation",
                Name = TestEnvironment.CustomLocationId
            };

            var receiver = new Receiver(ReceiverType.Syslog, "syslog-receiver1")
            {
                Syslog = new SyslogReceiver("0.0.0.0:6514")
            };

            var recordMap = new RecordMap[]
            {
                new RecordMap("body", "Body"),
                new RecordMap("time_unix_nano", "TimeGenerated")
            };

            var amwslApiConfig = new AzureMonitorWorkspaceLogsApiConfig(
                dataCollectionEndpointUri: TestEnvironment.DataCollectionEndpointUri,
                stream: TestEnvironment.DataCollectionStream,
                dataCollectionRule: TestEnvironment.DataCollectionRule,
                schema: new SchemaMap(recordMap)
            );

            var exporter = new Exporter(ExporterType.AzureMonitorWorkspaceLogs, "amw-exporter1") {
                AzureMonitorWorkspaceLogs = new AzureMonitorWorkspaceLogsExporter(amwslApiConfig)
            };

            var processor = new Processor(ProcessorType.Batch, "batch-processor1");

            var pipeline = new Pipeline(
                "logs-pipeline1",
                PipelineType.Logs,
                new[] { receiver.Name },
                new[] { exporter.Name });

            var service = new Service(new[] { pipeline });

            var properties = new PipelineGroupProperties(
                new[] { receiver },
                new[] { processor },
                new[] { exporter },
                service);

            var data = new PipelineGroupData(AzureLocation.EastUS)
            {
                ExtendedLocation = extendedLocation,
                Properties = properties,
            };

            var collection = resourceGroup.GetPipelineGroups();
            var lro = await collection.CreateOrUpdateAsync(WaitUntil.Completed, pipelineGroupName, data);
            return lro.Value;
        }

        [TestCase]
        [RecordedTest]
        public async Task CreateOrUpdate()
        {
            var resourceGroup = await CreateResourceGroup(DefaultSubscription, "pipelinegroup-rg", AzureLocation.EastUS);
            var pipelineGroupName = Recording.GenerateAssetName("testPipelineGroup-");

            var pipelineGroup = await CreatePipelineGroupAsync(resourceGroup, pipelineGroupName);

            Assert.IsNotNull(pipelineGroup);
            Assert.IsNotNull(pipelineGroup.Data);
            Assert.AreEqual(pipelineGroupName, pipelineGroup.Data.Name);
            Assert.IsNotNull(pipelineGroup.Data.Properties);
        }

        [TestCase]
        [RecordedTest]
        public async Task Get()
        {
            var resourceGroup = await CreateResourceGroup(DefaultSubscription, "pipelinegroup-rg", AzureLocation.EastUS);
            var pipelineGroupName = Recording.GenerateAssetName("testPipelineGroup-");

            var created = await CreatePipelineGroupAsync(resourceGroup, pipelineGroupName);
            PipelineGroupResource fetched = await created.GetAsync();

            Assert.IsNotNull(fetched);
            Assert.AreEqual(created.Data.Name, fetched.Data.Name);
        }

        [TestCase]
        [RecordedTest]
        public async Task Delete()
        {
            var resourceGroup = await CreateResourceGroup(DefaultSubscription, "pipelinegroup-rg", AzureLocation.EastUS);
            var pipelineGroupName = Recording.GenerateAssetName("testPipelineGroup-");

            var pipelineGroup = await CreatePipelineGroupAsync(resourceGroup, pipelineGroupName);
            await pipelineGroup.DeleteAsync(WaitUntil.Completed);
        }
    }
}
