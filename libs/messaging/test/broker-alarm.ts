import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const run = promisify(execFile);

// The RabbitMQ default. compose.yaml does not change it.
const DEFAULT_WATERMARK = '0.6';

const setWatermark = 'rabbitmqctl -q set_vm_memory_high_watermark';

// Ends the delayed restore of an earlier alarm. It would end the next alarm
// too early. The brackets keep pkill from matching its own shell.
const cancelRestore = "pkill -f '[s]leep 90;'";

/**
 * raiseMemoryAlarm lowers the memory limit of the compose broker below
 * what it already uses. RabbitMQ then stops reading from every connection
 * that publishes. A process inside the container restores the limit after
 * 90 seconds, even when the test run is killed before clearMemoryAlarm.
 */
export async function raiseMemoryAlarm(): Promise<void> {
  await inBroker(['-T'], `${cancelRestore}; true`);
  await inBroker(['-d'], `sleep 90; ${setWatermark} ${DEFAULT_WATERMARK}`);
  // The alarm starts at the next memory check of the broker, some time
  // after the command returned.
  await inBroker(
    ['-T'],
    `${setWatermark} absolute 1MiB; until rabbitmq-diagnostics -q alarms | grep -q 'Memory alarm'; do sleep 0.2; done`,
  );
}

export async function clearMemoryAlarm(): Promise<void> {
  await inBroker(
    ['-T'],
    `${cancelRestore}; ${setWatermark} ${DEFAULT_WATERMARK}`,
  );
}

async function inBroker(flags: string[], command: string): Promise<void> {
  await run('docker', [
    'compose',
    'exec',
    ...flags,
    'rabbitmq',
    'sh',
    '-c',
    command,
  ]);
}
