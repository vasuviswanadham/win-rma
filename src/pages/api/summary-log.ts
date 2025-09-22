import type { NextApiRequest, NextApiResponse } from 'next';
import fs from 'fs';
import path from 'path';
import yaml from 'js-yaml';
import { DefaultAzureCredential } from "@azure/identity";
import { SecretClient } from "@azure/keyvault-secrets";
import { BlobServiceClient, ContainerClient } from "@azure/storage-blob";

export default async function handler(req: NextApiRequest, res: NextApiResponse) {
  // Read config.yaml for dynamic path
  // const configPath = path.resolve(process.cwd(), 'config', 'config.yaml');
  // let logPath = '';
  
  // --- Read config.yaml ---
  const configPath = path.resolve(process.cwd(), "config", "config.yaml");
  const fileContents = fs.readFileSync(configPath, "utf-8");
  const config = yaml.load(fileContents) as {
    paths?: { azure_log_path?: string };
    report?: { type?: string; name?: string };
  };
  
  const reportType = config.report?.type || "";
  const reportName = config.report?.name || "";
  const azureLogPath = config.paths?.azure_log_path || "";
  const todayStr = new Date().toISOString().slice(0, 10); // YYYY-MM-DD

  // Build blob log paths
  const summaryBlob = `${azureLogPath}/${reportType}/${todayStr}/${reportName}/summary_${todayStr}.log`;
  
  // --- Key Vault setup ---
  const keyVaultName = "win-rma"; // replace with your vault name
  const secretName = "adls-connection-string";
  const kvUri = `https://${keyVaultName}.vault.azure.net/`;

  const credential = new DefaultAzureCredential();
  const secretClient = new SecretClient(kvUri, credential);

  // Fetch connection string from Key Vault
  const retrievedSecret = await secretClient.getSecret(secretName);
  const connectionString = retrievedSecret.value;
  console.log("Retrieved connection string:", connectionString);
  // --- Blob storage setup ---
  if (!connectionString) {
    throw new Error(`Secret ${secretName} not found in Key Vault or is empty.`);
  }

  const blobServiceClient = BlobServiceClient.fromConnectionString(connectionString);


  try {
    const containerName = "migration";
    const blobName = summaryBlob;

    console.log("Summary log blob path:", blobName);

    const containerClient = blobServiceClient.getContainerClient(containerName);
    const blobClient = containerClient.getBlobClient(blobName);

    // Check if blob exists
    const exists = await blobClient.exists();
    if (!exists) {
      res.status(404).send("Summary log not found at: " + blobName);
      return;
    }

    // Download log content
    const downloadResponse = await blobClient.download();
    const logContent = await streamToString(downloadResponse.readableStreamBody);

    if (!logContent.trim()) {
      res.status(200).send("Summary log is empty.");
      return;
    }

    res.status(200).send(logContent);
  } catch (err: unknown) {
    if (err instanceof Error) {
      res.status(500).send("Error reading summary log: " + err.message);
    } else {
      res.status(500).send("Error reading summary log: Unknown error");
    }
  }
};

// Helper: convert stream to string
async function streamToString(
  readableStream: NodeJS.ReadableStream | undefined | null
): Promise<string> {
  if (!readableStream) return "";
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    readableStream.on("data", (data) => chunks.push(Buffer.from(data)));
    readableStream.on("end", () => resolve(Buffer.concat(chunks).toString("utf-8")));
    readableStream.on("error", reject);
  });
}
