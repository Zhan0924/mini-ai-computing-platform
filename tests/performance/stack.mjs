import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { closeSync, openSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const root = fileURLToPath(new URL('../../', import.meta.url));
const env = { ...process.env, RELEASE_ID: '', SCHEDULER_POLICY: '' };
const inspectFormat = ['.Id', '.Name', '.Image', '.Config.Labels', '.Mounts', '.RestartCount', '.State']
  .map(key => `{{json ${key}}}`).join('\t');

// These are Linux container interfaces; the test runner itself can be on macOS or Linux.
const memoryCommand = `
  awk '/^VmRSS:/ { printf "rssBytes=%.0f\\n", $2 * 1024 }' /proc/1/status
  if [ -r /sys/fs/cgroup/memory.current ]; then
    printf 'cgroupBytes='; cat /sys/fs/cgroup/memory.current
    awk '/^anon / { print "anonymousBytes=" $2 }' /sys/fs/cgroup/memory.stat
  elif [ -r /sys/fs/cgroup/memory/memory.usage_in_bytes ]; then
    printf 'cgroupBytes='; cat /sys/fs/cgroup/memory/memory.usage_in_bytes
    awk '/^total_rss / { print "anonymousBytes=" $2 }' /sys/fs/cgroup/memory/memory.stat
  fi
  printf 'pid1FileDescriptors='; ls /proc/1/fd | wc -l
`;

function networkOverride(output, cidr) {
  assert.match(cidr, /^(?:0|[1-9]\d{0,2})(?:\.(?:0|[1-9]\d{0,2})){3}\/27$/,
    'QA_SUBNET must be an aligned IPv4 /27');
  const octets = cidr.slice(0, -3).split('.').map(Number);
  assert(octets.every(octet => octet <= 255) && octets[3] % 32 === 0, 'QA_SUBNET must be an aligned IPv4 /27');
  const privateSubnet = `${octets.join('.')}/28`;
  octets[3] += 16;
  const edgeSubnet = `${octets.join('.')}/28`;
  const path = resolve(output, 'networks.yaml');
  writeFileSync(path, `networks:
  private:
    ipam:
      config:
        - subnet: ${privateSubnet}
  edge:
    ipam:
      config:
        - subnet: ${edgeSubnet}
`, { flag: 'wx' });
  return path;
}

export class Stack {
  constructor(project, output, signal, qaSubnet) {
    this.project = project;
    this.output = output;
    this.signal = signal;
    this.compose = ['compose', '--project-name', project, '--project-directory', root,
      '--env-file', '/dev/null', '-f', resolve(root, 'compose.yaml'),
      '-f', resolve(root, 'tests/performance/compose.yaml')];
    if (qaSubnet) this.compose.push('-f', networkOverride(output, qaSubnet));
  }

  async docker(args, { cleanup = false, timeout = 20_000 } = {}) {
    try {
      const { stdout } = await exec('docker', args, {
        cwd: root, env, timeout, signal: cleanup ? undefined : this.signal, maxBuffer: 32 * 1024 * 1024,
      });
      return stdout.trim();
    } catch (error) {
      // Do not echo an entire argv, which includes SQL query text, or full Docker inspect data.
      throw new Error(`docker ${args[0]} failed: ${(error.stderr || error.code || error.message).toString().trim()}`);
    }
  }

  dc(args, options) {
    return this.docker([...this.compose, ...args], options);
  }

  async capture(args, name, cleanup = false) {
    const path = resolve(this.output, name);
    const fd = openSync(path, 'w');
    try {
      await new Promise((done, fail) => {
        const child = spawn('docker', [...this.compose, ...args], {
          cwd: root, env, signal: cleanup ? undefined : this.signal, stdio: ['ignore', fd, fd],
        });
        let error;
        child.on('error', err => { error = err; });
        const timeout = cleanup ? setTimeout(() => child.kill('SIGKILL'), 30_000) : undefined;
        child.once('close', (code, signal) => {
          clearTimeout(timeout);
          if (error || code !== 0) fail(new Error(`docker compose ${args[0]} failed (${error?.message ?? signal ?? code}); see ${path}`));
          else done();
        });
      });
    } finally {
      closeSync(fd);
    }
  }

  async start() {
    await this.capture(['up', '--build', '--wait', '--wait-timeout', '120', '--scale', 'worker=2'], 'build.log');
    const ids = (await this.dc(['ps', '--status', 'running', '-q', 'api', 'worker', 'db'])).split('\n');
    assert.equal(ids.length, 4, 'expected one API, two Workers and one PostgreSQL container');
    assert(ids.every(id => /^[a-f0-9]{12,64}$/.test(id)), 'unexpected Compose container IDs');
    this.containers = await this.inspect(ids);
    const services = this.containers.map(container => container.service).sort();
    assert.deepEqual(services, ['api', 'db', 'worker', 'worker']);
    const db = this.containers.find(container => container.service === 'db');
    assert(db.mounts.some(mount => mount.Type === 'volume' && mount.RW &&
      mount.Name === `${this.project}_pgdata` && mount.Destination === '/var/lib/postgresql/data'),
    'refusing SQL: PostgreSQL is not using this run’s disposable named volume');
    this.db = db.id;
    const endpoint = await this.dc(['port', 'api', '8080']);
    assert.match(endpoint, /^127\.0\.0\.1:[1-9][0-9]{0,4}$/, 'API must be published on a dynamic IPv4 loopback port only');
    this.origin = `http://${endpoint}`;
    return this.containers.map(({ id, name, service, image }) => ({ id, name, service, image }));
  }

  async inspect(ids) {
    const raw = await this.docker(['inspect', '--format', inspectFormat, ...ids]);
    return raw.split('\n').map(line => {
      const [id, fullName, image, labels, mounts, restartCount, state] = line.split('\t').map(field => JSON.parse(field));
      assert.equal(labels['com.docker.compose.project'], this.project, 'container belongs to another Compose project');
      const service = labels['com.docker.compose.service'];
      const instance = labels['com.docker.compose.container-number'];
      return {
        id, name: fullName.replace(/^\//, ''), instance: `${service}-${instance}`, image, service, mounts,
        restartCount, startedAt: state.StartedAt, status: state.Status, health: state.Health?.Status ?? null, oomKilled: state.OOMKilled,
      };
    });
  }

  async resources() {
    const containers = await this.inspect(this.containers.map(container => container.id));
    return Object.fromEntries(await Promise.all(containers.map(async container => {
      const { id, name, instance, service, restartCount, startedAt, status, health, oomKilled } = container;
      const user = service === 'db' ? ['--user', 'postgres'] : [];
      const raw = await this.docker(['exec', ...user, id, 'sh', '-ec', memoryCommand]);
      const memory = Object.fromEntries(raw.split('\n').map(line => {
        const [key, value] = line.split('=');
        assert(value?.trim() && Number.isFinite(Number(value)), `invalid resource sample for ${name}: ${line}`);
        return [key, Number(value)];
      }));
      assert(memory.rssBytes > 0 && memory.pid1FileDescriptors > 0, `missing process metrics for ${name}`);
      return [instance, { id, service, restartCount, startedAt, status, health, oomKilled,
        cgroupBytes: null, anonymousBytes: null, ...memory }];
    })));
  }

  async #runSQL(query, cleanup) {
    assert(this.db, 'refusing SQL before verifying the project and disposable volume');
    return this.docker(['exec', this.db, 'psql', '-XqAt', '-v', 'ON_ERROR_STOP=1',
      '-h', '/var/run/postgresql', '-U', 'postgres', '-d', 'platform', '-c', query], { cleanup });
  }

  sql(query, cleanup = false) {
    return this.#runSQL(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
      SET LOCAL statement_timeout = '8s'; ${query}; COMMIT;`, cleanup);
  }

  // Only between completed, independently reconciled workloads; no arbitrary write SQL entrypoint.
  resetDatabase() {
    // Acquire the cluster row lock first, in the same order as Worker transactions.
    return this.#runSQL(`BEGIN; SET LOCAL lock_timeout = '5s';
      UPDATE cluster SET generation = gen_random_uuid(), revision = 0 WHERE id = 'local';
      TRUNCATE operations, tasks, allocations RESTART IDENTITY; COMMIT;`);
  }

  logs() {
    return this.capture(['logs', '--no-color', '--timestamps'], 'compose.log', true);
  }

  async down() {
    // A signal can interrupt the pause command before the workload's finally block.
    let unpauseError;
    try {
      const paused = await this.dc(['ps', '--status', 'paused', '-q', 'worker'], { cleanup: true, timeout: 10_000 });
      if (paused) await this.docker(['unpause', ...paused.split('\n')], { cleanup: true, timeout: 10_000 });
    } catch (error) {
      unpauseError = error;
    }
    try {
      await this.dc(['down', '--volumes', '--remove-orphans', '--rmi', 'local', '--timeout', '6'], { cleanup: true, timeout: 60_000 });
    } catch (error) {
      if (unpauseError) throw new AggregateError([unpauseError, error], `${unpauseError.message}; ${error.message}`);
      throw error;
    }
  }
}
