using Azure.Identity;
using Azure.Messaging.EventHubs.Producer;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Builder;
using Microsoft.Extensions.Azure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = FunctionsApplication.CreateBuilder(args);

builder.ConfigureFunctionsWebApplication();

builder.Services
    .AddApplicationInsightsTelemetryWorkerService()
    .ConfigureFunctionsApplicationInsights();

// Register Azure clients
builder.Services.AddAzureClients(clientBuilder =>
{
    // Register Left Event Hub Producer Client
    var leftNamespace = Environment.GetEnvironmentVariable("LeftConnection__fullyQualifiedNamespace");
    var leftEventHubName = builder.Configuration["LeftEventHubName"];
    clientBuilder.AddEventHubProducerClientWithNamespace(leftNamespace, leftEventHubName)
        .WithName("LeftEventHub")
        .WithCredential(new DefaultAzureCredential());

    // Register Right Event Hub Producer Client
    var rightNamespace = Environment.GetEnvironmentVariable("RightConnection__fullyQualifiedNamespace");
    var rightEventHubName = builder.Configuration["RightEventHubName"];
    clientBuilder.AddEventHubProducerClientWithNamespace(rightNamespace, rightEventHubName)
        .WithName("RightEventHub")
        .WithCredential(new DefaultAzureCredential());
});

builder.Build().Run();
