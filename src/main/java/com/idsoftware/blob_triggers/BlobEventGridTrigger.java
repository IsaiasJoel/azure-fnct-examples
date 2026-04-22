package com.idsoftware.blob_triggers;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.BindingName;
import com.microsoft.azure.functions.annotation.BlobTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

public class BlobEventGridTrigger {
    @FunctionName("blobprocessor")
    public void run(
            @BlobTrigger(name = "file",
                    dataType = "binary",
                    path = "myblob/{name}"/*,
                    source = "EventGrid",
                    connection = "MyStorageAccountAppSetting"*/) byte[] content,
            @BindingName("name") String filename,
            final ExecutionContext context
    ) {
        context.getLogger().info("Name: " + filename + " Size: " + content.length + " bytes");
    }
}
