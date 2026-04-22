package com.idsoftware.blob_triggers;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.BindingName;
import com.microsoft.azure.functions.annotation.BlobInput;
import com.microsoft.azure.functions.annotation.BlobTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

public class BlobClientTrigger {

    /**
     * Based on this SDK https://learn.microsoft.com/en-us/azure/azure-functions/functions-reference-java#sdk-types
     * @param blob
     * @param file
     * @param ctx
     */
    @FunctionName("processBlob")
    public void run(
            @BlobTrigger(
                    name = "content",
                    path = "images/{name}",
                    connection = "AzureWebJobsStorage") BlobClient blob,
            @BindingName("name") String file,
            ExecutionContext ctx)
    {
        ctx.getLogger().info("Size = " + blob.getProperties().getBlobSize());
    }

    @FunctionName("containerOps")
    public void run(
            @BlobTrigger(
                    name = "content",
                    path = "images/{name}",
                    connection = "AzureWebJobsStorage") BlobContainerClient container,
            ExecutionContext ctx)
    {
        container.listBlobs()
                .forEach(b -> ctx.getLogger().info(b.getName()));
    }

    @FunctionName("checkAgainstInputBlob")
    public void run(
            @BlobInput(
                    name = "inputBlob",
                    path = "inputContainer/input.txt") BlobClient inputBlob,
            @BlobTrigger(
                    name = "content",
                    path = "images/{name}",
                    connection = "AzureWebJobsStorage",
                    dataType = "string") String triggerBlob,
            ExecutionContext ctx)
    {
        ctx.getLogger().info("Size = " + inputBlob.getProperties().getBlobSize());
    }
}
