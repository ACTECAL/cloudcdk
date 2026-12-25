import { ProviderNotConfiguredError } from './errors.ts';
import { AwsCloudDriver } from './drivers/aws.ts';
import { AzureCloudDriver } from './drivers/azure.ts';
import { GcpCloudDriver } from './drivers/gcp.ts';
import { LocalCloudDriver } from './drivers/local.ts';
import type { CloudDriver, DriverFactory } from './drivers/types.ts';
import type { CloudConfig } from './types.ts';

const driverRegistry = new Map<string, DriverFactory>();

export function registerBuiltinDrivers(): void {
  if (!driverRegistry.has('local')) {
    driverRegistry.set('local', (cfg) => new LocalCloudDriver(cfg));
  }
  if (!driverRegistry.has('aws')) {
    driverRegistry.set('aws', (cfg) => new AwsCloudDriver(cfg));
  }
  if (!driverRegistry.has('gcp')) {
    driverRegistry.set('gcp', (cfg) => new GcpCloudDriver(cfg));
  }
  if (!driverRegistry.has('azure')) {
    driverRegistry.set('azure', (cfg) => new AzureCloudDriver(cfg));
  }
}

registerBuiltinDrivers();

/**
 * Registers a custom cloud driver factory under the given provider name.
 * Allows extending @cloudcdk/sdk with additional clouds or custom mocks.
 */
export function registerDriver(provider: string, factory: DriverFactory): void {
  if (!provider || !provider.trim()) {
    throw new ProviderNotConfiguredError('Provider name must be non-empty');
  }
  driverRegistry.set(provider.toLowerCase(), factory);
}

export function listRegisteredDrivers(): string[] {
  return Array.from(driverRegistry.keys()).sort();
}

export function resolveProviderName(config?: CloudConfig): string {
  const raw = config?.provider ?? process.env.CLOUD_PROVIDER;
  if (!raw || !raw.trim()) {
    throw new ProviderNotConfiguredError(
      'No cloud provider configured. Pass { provider: "aws" | "gcp" | "azure" | "local" } or set CLOUD_PROVIDER.',
    );
  }
  return raw.trim().toLowerCase();
}

export function createDriver(config: CloudConfig = {}): CloudDriver {
  const provider = resolveProviderName(config);
  const factory = driverRegistry.get(provider);
  if (!factory) {
    throw new ProviderNotConfiguredError(
      `Unknown cloud provider "${provider}". Registered providers: ${listRegisteredDrivers().join(', ')}`,
      { provider },
    );
  }
  return factory(config);
}
