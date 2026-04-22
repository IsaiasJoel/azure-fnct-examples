package com.idsoftware.blob_triggers;

import com.azure.messaging.eventhubs.EventData;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubProducerClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.specialized.BlobInputStream;
import com.function.model.Sales;
import com.function.model.SalesOpening;
import com.function.model.SalesResponse;
import com.function.model.Summary;
import com.function.util.Constants;
import com.function.util.Util;
import com.google.gson.Gson;
import com.microsoft.applicationinsights.TelemetryClient;
import com.microsoft.applicationinsights.telemetry.TelemetryContext;
import com.microsoft.azure.functions.OutputBinding;
import com.microsoft.azure.functions.annotation.BindingName;
import com.microsoft.azure.functions.annotation.BlobOutput;
import com.microsoft.azure.functions.annotation.BlobTrigger;
import com.microsoft.azure.functions.annotation.FunctionName;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Azure Functions with Azure Blob trigger.
 */
public class BlobTriggerToProducerEventHub {

    private final TelemetryClient telemetryClient;

    public BlobTriggerToProducerEventHub() {
        this.telemetryClient = new TelemetryClient();
        TelemetryContext context = telemetryClient.getContext();
        String className = this.getClass().getSimpleName();
        if (className.contains("$$")) {
            className = className.substring(0, className.indexOf("$$"));
        }
        context.getOperation().setName(Constants.LOG_INIT + className);
    }

    /**
     * This function will be invoked when a new or updated blob is detected at the specified path.
     * The blob contents are provided as input to this function.
     */
    @FunctionName("FilesDataEvent")
    public void run(
            @BlobTrigger(
                    name = "content",
                    dataType = "binary",
                    path = "filesruv/{fileName}",
                    connection = "AzureWebJobsStorage"
            ) byte[] content,
            @BindingName("fileName") String fileName,
            @BlobOutput(
                    name = "outputBlob",
                    dataType = "binary",
                    path = "filesprocessed/{fileName}",
                    connection = "AzureWebJobsStorage"
            ) OutputBinding<byte[]> outputBlob
    ) {
        this.telemetryClient.trackTrace(
                "La función desencadenante de Java Blob procesó un blob. Nombre: "
                        + fileName + "\n Tamaño: " + content.length + " Bytes"
        );

        try {
            this.telemetryClient.trackTrace("Incio Function Files Ruv");
            if (content.length > 0) {
                flujoEventos(fileName, content);
            } else {
                this.telemetryClient.trackTrace("El archivo " + fileName + " no contiene datos.");
                return;
            }
        } catch (Exception e) {
            this.telemetryClient.trackTrace("Se produjo un error: " + e.getMessage());
        }

        this.telemetryClient.trackTrace("Flujo completado Files Ruv");
    }

    private void flujoEventos(String fileName, byte[] content) {

        SalesOpening salesOpening = new SalesOpening();

        this.telemetryClient.trackTrace("Incio Flujo Eventos");

        List<String> fileArray = Arrays.asList(fileName.split("_"));
        String fileNameSinProccess = fileArray.get(0);
        for (int i = 1; i < fileArray.size() - 1; i++) {
            fileNameSinProccess += "_" + fileArray.get(i);
        }

        Summary summary = getFileCtrl(fileName);

        if (!summary.getFileName().equals(fileNameSinProccess)) {
            this.telemetryClient.trackTrace(
                    "No coincide el nombre del archivo que esta dentro del control: "
                            + summary.getFileName()
                            + " con el archivo: "
                            + fileNameSinProccess
            );
            this.telemetryClient.trackTrace("Se finaliza el function");
            return;
        }

        if (summary.getRecords() == 0) {
            this.telemetryClient.trackTrace("El archivo de control indica que no hay registros");
            this.telemetryClient.trackTrace("Se finaliza el function");
            return;
        }

        String fileContent = new String(content, StandardCharsets.UTF_8);

        // Procesar el contenido del archivo
        List<Sales> ventasList = new ArrayList<>();
        String[] lines = fileContent.split("\r\n");
        String[] values;
        Sales venta;

        for (String line : lines) {
            values = line.split("\\|");
            venta = Sales.builder()
                    .codClaveVenta(values[0].trim())
                    .tipProductoBcaMinorista(values[1].trim())
                    .fecVenta(values[2])
                    .codClaveUnicoClid(values[3].trim())
                    .codMes(Util.parseInt(values[4].trim()))
                    .codInternoComputacional(values[5].trim())
                    .codVendedor(values[6].trim())
                    .mtoVenta(Util.parseBigDecimal(values[7].trim()))
                    .codMoneda(values[8].trim())
                    .codProducto(values[9].trim())
                    .codSolicitud(values[10].trim())
                    .tipVtaProductoBcaMinorista(values[11].trim())
                    .codProductoAplicativo(values[12].trim())
                    .codEstVtaProdBcaMinorista(Util.parseInt(values[13].trim()))
                    .codSisVtaProdBcaMinorista(values[14].trim())
                    .flgPremio(values[15].trim())
                    .build();

            ventasList.add(venta);
        }

        // Opening
        this.telemetryClient.trackTrace("Inicio apertura de eventos.");

        int total = ventasList.size() / Constants.BATCH_SIZE;
        int totalSummary = summary.getRecords() / Constants.BATCH_SIZE;
        int residuo = ventasList.size() % Constants.BATCH_SIZE;
        int residuoSummary = summary.getRecords() % Constants.BATCH_SIZE;

        if (residuo > 0) {
            total += 1;
        }

        if (residuoSummary > 0) {
            totalSummary += 1;
        }

        List<String> filenameArray = Arrays.asList(fileName.split("_"));
        String processId = filenameArray.get(filenameArray.size() - 1)
                .substring(0, filenameArray.get(filenameArray.size() - 1).length() - 4);

        List<String> realfilenameArray = Arrays.asList(fileName.split("_"));
        String newFileName = realfilenameArray.get(0);
        for (int i = 1; i < realfilenameArray.size() - 1; i++) {
            newFileName += "_" + realfilenameArray.get(i);
        }

        salesOpening.setProcessId(processId);

        if (summary.getRecords().equals(ventasList.size())) {
            this.telemetryClient.trackTrace(
                    "El archivo de control COINCIDE con "
                            + summary.getRecords()
                            + " frente a los "
                            + ventasList.size()
                            + " del archivo RUV"
            );
        } else {
            this.telemetryClient.trackTrace(
                    "El tamaño de registros NO COINCIDE : Archivo de Control tiene : "
                            + summary.getRecords()
                            + " registros y archivo RUV tiene "
                            + ventasList.size()
                            + " registros"
            );
            this.telemetryClient.trackTrace("Se finaliza el function");
            return;
        }

        salesOpening.setTotalDetails(summary.getRecords());
        salesOpening.setTotalBatchs(totalSummary);
        salesOpening.setFileName(newFileName);
        salesOpening.setStatus("P");
        salesOpening.setTotalHash("");
        salesOpening.setTimestamp(summary.getFecha());

        this.telemetryClient.trackTrace("Inicio apertura de eventos.");
        this.telemetryClient.trackTrace("Incio conexion event hub 0");

        EventHubProducerClient producerClientOpening = new EventHubClientBuilder()
                .connectionString(
                        System.getenv("EventHub0Connection"),
                        System.getenv("EventHub0Name")
                )
                .buildProducerClient();

        this.telemetryClient.trackTrace("Conexion event hub 0 exitosa");

        sendOpening(producerClientOpening, salesOpening);

        this.telemetryClient.trackTrace("Fin apertura de eventos.");

        this.telemetryClient.trackTrace("Inicio evento de lotes.");
        this.telemetryClient.trackTrace("Incio conexion event hub 1");

        EventHubProducerClient producerClient = new EventHubClientBuilder()
                .connectionString(
                        System.getenv("EventHub1Connection"),
                        System.getenv("EventHub1Name")
                )
                .buildProducerClient();

        this.telemetryClient.trackTrace("Conexion event hub 1 exitosa");

        // Envio de lotes
        int totalVentas = ventasList.size();
        int sentRecords = 0;

        SalesResponse salesResponse = new SalesResponse();
        salesResponse.setFileName(fileName);
        salesResponse.setProcessId(processId);
        salesResponse.setTypeMassive(true);
        salesResponse.setTotalRecords(totalVentas);

        for (int i = 0; i < totalVentas; i += Constants.BATCH_SIZE) {
            int endIndex = Math.min(i + Constants.BATCH_SIZE, totalVentas);
            List<Sales> batch = ventasList.subList(i, endIndex);

            String tipo = "Lote " + (i / Constants.BATCH_SIZE + 1) + " con " + batch.size() + " registros";

            sentRecords += batch.size();

            logSalesBatch(batch, newFileName, tipo);

            salesResponse.setData(batch);
            salesResponse.setSentRecords(sentRecords);

            sendSalesBatch(producerClient, salesResponse);
        }

        this.telemetryClient.trackTrace("Fin evento de lotes.");

        moveProcessedFile(fileName, content);
        moveControlFile(fileName);
        this.telemetryClient.trackTrace("Fin Flujo Eventos");
    }

    /**
     * Bloque reconstruido por continuidad de las capturas.
     */
    private void sendSalesBatch(EventHubProducerClient producerClient, SalesResponse salesResponse) {
        this.telemetryClient.trackTrace("Incio envio de lotes a eventhub 1");
        try {
            Gson gson = new Gson();
            String jsonData = gson.toJson(salesResponse);
            this.telemetryClient.trackTrace("Evento de lote: " + jsonData);

            EventData eventData = new EventData(jsonData.getBytes(StandardCharsets.UTF_8));
            List<EventData> eventDataList = new ArrayList<>();
            eventDataList.add(eventData);

            producerClient.send(eventDataList);
            this.telemetryClient.trackTrace("Evento de lote producido con exito.");
        } catch (Exception ex) {
            this.telemetryClient.trackTrace("Error en envio de lotes a eventhub 1: " + ex.getMessage());
        }

        this.telemetryClient.trackTrace("Fin envio de lotes a eventhub 1");
    }

    private void logSalesBatch(List<Sales> salesBatch, String filename, String tipo) {
        this.telemetryClient.trackTrace("Incio metodo logSalesBatch()");
        this.telemetryClient.trackTrace("SalesBatch: " + tipo);

        SalesResponse response = new SalesResponse();
        response.setFileName(filename);
        response.setData(salesBatch);
        response.setRecord(salesBatch.size());

        Gson gson = new Gson();
        String jsonData = gson.toJson(response);

        this.telemetryClient.trackTrace(
                "Enviando " + tipo + " archivo " + response.getFileName()
                        + " con " + response.getRecord() + " registros."
        );

        this.telemetryClient.trackTrace("Fin metodo logSalesBatch()");
    }

    private void moveProcessedFile(String fileName, byte[] content) {
        this.telemetryClient.trackTrace("Incio de movimiento de archivo ruv procesado");
        try {
            String newFileName = generateFileNameWithTimestamp(fileName);

            BlobServiceClient blobServiceClient = new BlobServiceClientBuilder()
                    .connectionString(System.getenv("AzureWebJobsStorage"))
                    .buildClient();

            // Obtener referencia al blob original en el contenedor fuente
            BlobContainerClient sourceContainerClient = blobServiceClient.getBlobContainerClient("filesruv");
            BlobClient sourceBlobClient = sourceContainerClient.getBlobClient(fileName);

            // Subir el contenido al contenedor destino con nuevo nombre
            BlobContainerClient destinationContainerClient = blobServiceClient.getBlobContainerClient("filesprocessed");
            BlobClient destinationBlobClient = destinationContainerClient.getBlobClient(newFileName);
            destinationBlobClient.upload(new ByteArrayInputStream(content), content.length, true);

            this.telemetryClient.trackTrace("Archivo ruv procesado y movido: " + newFileName + " a filesprocessed");
            sourceBlobClient.delete();
            this.telemetryClient.trackTrace("Archivo ruv original eliminado: " + fileName + " de filesruv");
        } catch (Exception e) {
            this.telemetryClient.trackTrace("Se produjo un error al mover el archivo ruv: " + e.getMessage());
        }

        this.telemetryClient.trackTrace("Fin de movimiento de archivo ruv procesado");
    }

    private String generateFileNameWithTimestamp(String fileName) {
        this.telemetryClient.trackTrace("Incio de generacion de nombre de archivo con timestamp");

        LocalDateTime now = LocalDateTime.now();
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
        String timestamp = now.format(formatter);

        int dotIndex = fileName.lastIndexOf(".");
        if (dotIndex != -1) {
            String name = fileName.substring(0, dotIndex);
            String extension = fileName.substring(dotIndex);
            this.telemetryClient.trackTrace("Fin de generacion de nombre de archivo con timestamp con extension.");
            return name + "_" + timestamp + extension;
        } else {
            this.telemetryClient.trackTrace("Fin de generacion de nombre de archivo con timestamp sin extension.");
            return fileName + "_" + timestamp;
        }
    }

    private void sendOpening(EventHubProducerClient producerClient, SalesOpening opening) {
        this.telemetryClient.trackTrace("Incio envio de lotes a eventhub 0");
        try {
            Gson gson = new Gson();
            String jsonData = gson.toJson(opening);
            this.telemetryClient.trackTrace("Evento de apertura: " + jsonData);

            EventData eventData = new EventData(jsonData.getBytes(StandardCharsets.UTF_8));

            this.telemetryClient.trackTrace(
                    "Produciendo evento de apertura del archivo: "
                            + opening.getFileName()
                            + " con processId "
                            + opening.getProcessId()
            );

            List<EventData> eventDataList = new ArrayList<>();
            eventDataList.add(eventData);

            producerClient.send(eventDataList);
            this.telemetryClient.trackTrace("Evento de apertura producido con exito.");
        } catch (Exception ex) {
            this.telemetryClient.trackTrace("Error en el envio de lotes a eventhub 0: " + ex.getMessage());
        }

        this.telemetryClient.trackTrace("Fin envio de lotes a eventhub 0");
    }

    private void moveControlFile(String fileName) {
        this.telemetryClient.trackTrace("Incio de movimiento de archivo de control procesado");
        try {
            BlobServiceClient blobServiceClient = new BlobServiceClientBuilder()
                    .connectionString(System.getenv("AzureWebJobsStorage"))
                    .buildClient();

            List<String> realfilenameArray = Arrays.asList(fileName.split("_"));
            String ctrlFileName = realfilenameArray.get(0);
            for (int i = 1; i < realfilenameArray.size(); i++) {
                if (i == realfilenameArray.size() - 1) {
                    ctrlFileName += "_CTRL";
                }
                ctrlFileName += "_" + realfilenameArray.get(i);
            }

            // Obtener referencia al blob original en el contenedor fuente
            BlobContainerClient sourceContainerClient = blobServiceClient.getBlobContainerClient("filesopening");
            BlobClient sourceBlobClient = sourceContainerClient.getBlobClient(ctrlFileName);
            BlobInputStream blobInputStream = sourceBlobClient.openInputStream();

            // Leer el contenido del blob en un búfer
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int bytesRead;

            while ((bytesRead = blobInputStream.read(buffer)) != -1) {
                outputStream.write(buffer, 0, bytesRead);
            }

            // Obtener los datos del blob como un arreglo de bytes
            byte[] blobData = outputStream.toByteArray();

            // Subir el contenido al contenedor destino
            BlobContainerClient destinationContainerClient = blobServiceClient.getBlobContainerClient("filesprocessed");
            BlobClient destinationBlobClient =
                    destinationContainerClient.getBlobClient(generateFileNameWithTimestamp(ctrlFileName));

            destinationBlobClient.upload(new ByteArrayInputStream(blobData), blobData.length, true);

            this.telemetryClient.trackTrace(
                    "Archivo de control procesado y movido: " + ctrlFileName + " a filesprocessed"
            );

            sourceBlobClient.delete();
            this.telemetryClient.trackTrace("Archivo de control original eliminado: " + fileName + " de filesruv");

        } catch (Exception e) {
            this.telemetryClient.trackTrace(
                    "Se produjo un error al mover el archivo de control: " + e.getMessage()
            );
        }

        this.telemetryClient.trackTrace("Fin de movimiento de archivo de control procesado");
    }

    private Summary getFileCtrl(String fileName) {
        this.telemetryClient.trackTrace("Incio obtencion de archivo de control");

        Summary summary = new Summary();

        try {
            BlobServiceClient blobServiceClient = new BlobServiceClientBuilder()
                    .connectionString(System.getenv("AzureWebJobsStorage"))
                    .buildClient();

            List<String> realfilenameArray = Arrays.asList(fileName.split("_"));
            String ctrlFileName = realfilenameArray.get(0);
            for (int i = 1; i < realfilenameArray.size(); i++) {
                if (i == realfilenameArray.size() - 1) {
                    ctrlFileName += "_CTRL";
                }
                ctrlFileName += "_" + realfilenameArray.get(i);
            }

            this.telemetryClient.trackTrace("Buscando archivo de control " + ctrlFileName + " en filesopening.");

            // Obtener referencia al blob original en el contenedor fuente
            BlobContainerClient sourceContainerClient = blobServiceClient.getBlobContainerClient("filesopening");
            BlobClient sourceBlobClient = sourceContainerClient.getBlobClient(ctrlFileName);
            BlobInputStream blobInputStream = sourceBlobClient.openInputStream();

            this.telemetryClient.trackTrace(
                    "Archivo de control " + ctrlFileName + " encontrado en filesopening."
            );

            // Leer el contenido del blob en un búfer
            ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int bytesRead;

            while ((bytesRead = blobInputStream.read(buffer)) != -1) {
                outputStream.write(buffer, 0, bytesRead);
            }

            // Obtener los datos del blob como un arreglo de bytes
            byte[] blobData = outputStream.toByteArray();
            String fileContent = new String(blobData, StandardCharsets.UTF_8);
            String[] values = fileContent.split("\\|");

            summary.setFileName(values[0]);
            summary.setRecords(Util.parseInt(values[1]));
            summary.setFecha(Util.converStringToTimestamp(values[2]));

            List<String> filenameArray = Arrays.asList(fileName.split("_"));
            String processId = filenameArray.get(filenameArray.size() - 1)
                    .substring(0, filenameArray.get(filenameArray.size() - 1).length() - 4);

            summary.setProcessId(processId);

            this.telemetryClient.trackTrace("Archivo de control obtenido: " + fileContent);

        } catch (Exception e) {
            this.telemetryClient.trackTrace(
                    "Se produjo un error al obtener el archivo de control: " + e.getMessage()
            );
        }

        this.telemetryClient.trackTrace("Fin obtencion de archivo de control");
        return summary;
    }
}