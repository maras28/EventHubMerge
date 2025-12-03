using System;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Azure;
using Microsoft.Extensions.Logging;

namespace EventHubMerge;
public class MergeOps
{
    const string leftEventHubNameEnvVariable = "%LeftEventHubName%";
    readonly string leftEventHubName = Environment.GetEnvironmentVariable("LeftEventHubName");
    const string leftEventHubConnection = "LeftConnection";
    const string leftEventHubConsumerGroup = "%LeftConsumerGroup%";

    const string rightEventHubNameEnvVariable = "%RightEventHubName%";
    readonly string rightEventHubName = Environment.GetEnvironmentVariable("RightEventHubName");
    const string rightEventHubConnection = "RightConnection";
    const string rightEventHubConsumerGroup = "%RightConsumerGroup%";
    private readonly ILogger<MergeOps> _logger;

    private readonly EventHubProducerClient _leftClient;
    private readonly EventHubProducerClient _rightClient;

    public MergeOps(ILogger<MergeOps> logger, IAzureClientFactory<EventHubProducerClient> clientFactory)
    {
        _logger = logger;
        
        _leftClient = clientFactory.CreateClient("LeftEventHub");
        _rightClient = clientFactory.CreateClient("RightEventHub");
    }

    [Function("MergeLeft")]
    [ExponentialBackoffRetry(-1, "00:00:05", "00:05:00")]
    public Task MergeLeft([EventHubTrigger(leftEventHubNameEnvVariable, ConsumerGroup = leftEventHubConsumerGroup, Connection = leftEventHubConnection)] EventData[] events)
    {
            return EventHubReplicationTasks.ConditionalForwardToEventHub(events, _rightClient, _logger, (inputEvent) =>
            {
                if (!inputEvent.Properties.ContainsKey("repl-target") ||
                     !string.Equals(inputEvent.Properties["repl-target"] as string, leftEventHubName))
                {
                    inputEvent.Properties["repl-target"] = rightEventHubName;
                    return inputEvent;
                }
                return null;
            });
    }

    [Function("MergeRight")]
    [ExponentialBackoffRetry(-1, "00:00:05", "00:05:00")]
    public Task MergeRight([EventHubTrigger(rightEventHubNameEnvVariable, ConsumerGroup = rightEventHubConsumerGroup,Connection = rightEventHubConnection)] EventData[] events)
    {
        return EventHubReplicationTasks.ConditionalForwardToEventHub(events, _leftClient, _logger, (inputEvent) =>
        {
            if (!inputEvent.Properties.ContainsKey("repl-target") ||
                !string.Equals(inputEvent.Properties["repl-target"] as string, rightEventHubName))
            {
                inputEvent.Properties["repl-target"] = leftEventHubName;
                return inputEvent;
            }
            return null;
        });
    }

}