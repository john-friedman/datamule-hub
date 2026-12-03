import { api_response, ApiError, billing_result, checked_fetch, collect, get_api_key, is_node, node_module, parallel, save } from './core.js';
import { candidates, delta_dates, last_delta_date, delta_link } from './datasets.js';
import { merge_schema, parquet_source, parquet_rows, parquet_stream } from './parquet.js';
import { sized } from './io.js';
import type { DownloadOptions, DatasetResult } from './datasets.js';
import type { Billing, Row, RequestOptions } from './types.js';

const file_pattern = /^(\d{4})\/(0[1-9]|1[0-2])\/(part|delta|filing)-[a-f0-9]{64}\.parquet$/;
export function dataset_name(value: string): string | undefined {
  let name = value.trim().replace(/^\/+|\/+$/g, '');
  if (/^(metadata|monitor-dumps|sec-filings)\//.test(name)) return;
  if (['filer_metadata', 'filer_names', 'submissions_metadata', 'sec_master_submissions', 'sec_master_submissions_table', 'sec_submission_details', 'sec_submission_details_table', 'sec_accession_cik', 'sec_accession_cik_table', 'sec_documents', 'sec_documents_table'].includes(name)) return;
  name = name.replace(/^datasets2?\//, '').replace(/\/data\.parquet$/, '').replace(/^xmltables\//, 'xml2tables/');
  if (name === 'simple_xbrl_table') name = 'simple_xbrl';
  if (name === 'standardized_text') name = 'standardized_text/doc2struct';
  if (/^filing_metadata_(filings|entities|former_companies|series|classes)$/.test(name)) name = `metadata/${name}`;
  if (/^[A-Za-z0-9_-]+$/.test(name) && name !== 'simple_xbrl') name = `xml2tables/${name}`;
  if (!/^(simple_xbrl|standardized_text\/doc2struct|(?:xml2tables|metadata)\/[A-Za-z0-9_-]+)$/.test(name)) throw new TypeError('Invalid dataset.');
  return name;
}
export function header_billing(headers: Headers): Billing {
  const result: Billing = {};
  for (const [key, name] of Object.entries({ total_charge: 'X-Datamule-Cost', remaining_balance: 'X-Datamule-Remaining-Balance', remaining_api_key_credits: 'X-Datamule-Remaining-Api-Key-Credits' })) {
    const value = headers.get(name);
    if (value !== null) result[key] = Number(value);
  }
  return result;
}
function selection(options: { year?: number; month?: number }): string {
  if (options.year !== undefined && (!Number.isInteger(options.year) || options.year < 1993 || options.year > new Date().getUTCFullYear())) throw new TypeError('year must be a valid filing year.');
  if (options.month !== undefined && (options.year === undefined || !Number.isInteger(options.month) || options.month < 1 || options.month > 12)) throw new TypeError('month requires year and an integer between 1 and 12.');
  return options.year === undefined ? '' : String(options.year) + (options.month === undefined ? '' : `/${String(options.month).padStart(2, '0')}`);
}
export async function get_paths(dataset: string, options: RequestOptions & { year?: number; month?: number } = {}) {
  const name = dataset_name(dataset);
  if (!name) throw new TypeError('This dataset does not use monthly partitions.');
  const period = selection(options);
  const response = await api_response('/v3/get-dataset-paths', options, { dataset: name, ...(options.year === undefined ? {} : { year: options.year }) });
  const data = await response.json() as { paths?: unknown };
  const prefix = `datasets2/${name}/`;
  if (!Array.isArray(data.paths) || data.paths.some((key: unknown) => typeof key !== 'string' || !key.startsWith(prefix) || !file_pattern.test(key.slice(prefix.length)) || key.includes('/filing-')) || new Set(data.paths).size !== data.paths.length) throw new Error('Invalid dataset paths.');
  const base = new URL(response.headers.get('X-Dataset-Download-Base') ?? 'https://api.datamule.xyz/v3/dataset-download');
  if (base.protocol !== 'https:' || base.username || base.password || base.search || base.hash) throw new Error('Invalid dataset download origin.');
  const as_of = Number(response.headers.get('X-Dataset-As-Of'));
  if (!response.headers.has('X-Dataset-As-Of') || !Number.isSafeInteger(as_of) || as_of < 0) throw new Error('Dataset timestamp is missing.');
  return { paths: (data.paths as string[]).filter(key => !period || key.slice(prefix.length).startsWith(period + "/")), download_base: base.href.replace(/\/$/, ''), as_of, billing: header_billing(response.headers) };
}
function key_month(key: string): string {
  const date = key.split('/')[key.startsWith('sec-filings/standardized_text/') ? 3 : 2]!;
  return date.slice(0, 7).replace('-', '/');
}
export async function download_partitioned(dataset: string, options: DownloadOptions): Promise<DatasetResult> {
  const name = dataset_name(dataset)!;
  const mode = options.from_storage ?? 'both';
  if (!['daily', 'delta', 'both'].includes(mode)) throw new TypeError('Invalid from_storage.');
  const period = selection(options);
  if (options.accession && mode === 'daily') throw new TypeError('accession requires per-filing storage.');
  const root = options.filename ?? `${name.replaceAll('/', '_')}${period ? `-${period.replace('/', '-')}` : ''}`;
  const fs = is_node() && !options.write_file ? await node_module<typeof import('node:fs/promises')>('node:fs/promises') : undefined;
  const path = fs ? await node_module<typeof import('node:path')>('node:path') : undefined;
  if (fs) await fs.mkdir(root, { recursive: true });
  const real_root = fs ? await fs.realpath(root) : root;
  async function target(relative: string): Promise<string> {
    if (!file_pattern.test(relative)) throw new Error('Invalid dataset output path.');
    const result = `${root}/${relative}`;
    if (fs && path) {
      await fs.mkdir(path.dirname(result), { recursive: true });
      const parent = await fs.realpath(path.dirname(result));
      const child = path.relative(real_root, parent);
      if (child.startsWith('..') || path.isAbsolute(child)) throw new Error('Dataset output escapes its directory.');
      try { if ((await fs.lstat(result)).isSymbolicLink()) throw new Error('Dataset output cannot be a symlink.'); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error; }
    }
    return result;
  }
  const bills: Billing[] = [], files = new Map<string, number>();
  let listing: Awaited<ReturnType<typeof get_paths>> | undefined;
  if (mode !== 'delta' && !options.accession) for (let attempt = 0; attempt < 3; attempt++) {
    listing = await get_paths(dataset, options); bills.push(listing.billing);
    const current = listing;
    try {
      files.clear();
      for await (const result of parallel(current.paths, options.max_workers ?? 8, async key => {
        const output = await target(key.slice(`datasets2/${name}/`.length));
        // Files are installed atomically; completed hashes can be reused locally.
        if (fs) try { const info = await fs.stat(output); if (info.isFile() && info.size > 8) return { output, size: info.size }; } catch { /* Download missing files. */ }
        const response = await checked_fetch(`${current.download_base}/${key}`, { headers: { Authorization: `Bearer ${get_api_key(options.api_key)}`, 'Accept-Encoding': 'identity' } }, options);
        bills.push(header_billing(response.headers));
        if (!response.body || !response.headers.has('content-length')) throw new Error('Dataset file is missing its body or size.');
        const expected = Number(response.headers.get('content-length'));
        const crypto = fs ? await node_module<typeof import('node:crypto')>('node:crypto') : undefined;
        const hash = crypto?.createHash('sha256'); let received = 0;
        const body = response.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
          transform(chunk, controller) { received += chunk.length; hash?.update(chunk); controller.enqueue(chunk); },
          flush() { if (received !== expected || (hash && hash.digest('hex') !== key.split('/').at(-1)!.replace(/^(part|delta)-/, '').slice(0, -8))) throw new Error('Incomplete or corrupt dataset part.'); },
        }));
        return { output, size: await save(output, body, options) };
      })) files.set(result.output, result.size);
      break;
    } catch (error) { if (!(error instanceof ApiError) || error.status !== 404 || attempt === 2) throw error; }
  }
  const table = name === 'simple_xbrl' ? undefined : name.startsWith('standardized_text/') ? 'standardized_text' : name.split('/')[1];
  const { normalize_accessions } = await import('./utils.js');
  const accessions = normalize_accessions(options.accession);
  const dates = listing ? delta_dates(listing.as_of, new Date()) : [last_delta_date(new Date()).toISOString().slice(0, 10)];
  const selected_dates = period ? dates.filter(date => date.replaceAll('-', '/').startsWith(period + '/')) : dates;
  const keys = mode === 'daily' || (!accessions && !selected_dates.length) ? new Set<string>() : await candidates(table, selected_dates, accessions, options);
  const selected = [...keys].filter(key => !period || (key_month(key) + '/').startsWith(period + '/'));
  const object_keys: string[] = [];
  for await (const result of parallel(selected, options.max_workers ?? 4, async key => {
    const link = await delta_link(key, options); if (!link) return;
    bills.push(link.billing);
    const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(key)));
    const id = [...digest].map(b => b.toString(16).padStart(2, '0')).join('');
    const output = await target(`${key_month(key)}/filing-${id}.parquet`);
    // The legacy CloudFront token authorizes one GET, not repeated range reads.
    const response = await checked_fetch(link.download_url, {}, options);
    if (!response.body) throw new Error('Missing per-filing body.');
    const body = sized(response.body, link.size_bytes);
    const local_fs = is_node() ? await node_module<typeof import('node:fs/promises')>('node:fs/promises') : undefined;
    let directory: string | undefined;
    try {
      let file;
      if (local_fs) {
        const os = await node_module<typeof import('node:os')>('node:os');
        const path = await node_module<typeof import('node:path')>('node:path');
        directory = await local_fs.mkdtemp(path.join(os.tmpdir(), 'datamule-filing-'));
        const temporary = path.join(directory, 'source.parquet');
        const byteLength = await save(temporary, body, { ...options, write_file: undefined });
        file = { byteLength, async slice(start: number, end = byteLength) {
          if (start < 0) start += byteLength;
          if (end < 0) end += byteLength;
          const bytes = new Uint8Array(end - start), handle = await local_fs.open(temporary, 'r');
          try {
            let offset = 0;
            while (offset < bytes.length) {
              const { bytesRead } = await handle.read(bytes, offset, bytes.length - offset, start + offset);
              if (!bytesRead) throw new Error('Truncated local filing.');
              offset += bytesRead;
            }
          } finally { await handle.close(); }
          return bytes.buffer;
        } };
      } else {
        const bytes = await collect(body, options.max_buffer_bytes ?? 32 * 1024 * 1024);
        file = { byteLength: bytes.length, async slice(start: number, end = bytes.length) { return bytes.slice(start, end).buffer as ArrayBuffer; } };
      }
      const source = await parquet_source(file, key);
      const rows = (async function* (): AsyncGenerator<Row> {
        for await (const row of parquet_rows(source, options, undefined, true)) {
          row._sourceKey = key;
          if (!table && row.filingDate === undefined) row.filingDate = key.split('/')[2];
          yield row;
        }
      })();
      const size = await save(output, parquet_stream(rows, merge_schema([source], true, !table), options), options);
      return { output, size, key };
    } finally { if (directory) await local_fs!.rm(directory, { recursive: true, force: true }); }

  })) if (result) { files.set(result.output, result.size); object_keys.push(result.key); }
  if (fs) for (const y of await fs.readdir(root, { withFileTypes: true })) {
    if (!y.isDirectory() || !/^\d{4}$/.test(y.name) || (options.year && y.name !== String(options.year))) continue;
    for (const m of await fs.readdir(`${root}/${y.name}`, { withFileTypes: true })) {
      if (!m.isDirectory() || !/^(0[1-9]|1[0-2])$/.test(m.name)) continue;
      for (const file of await fs.readdir(`${root}/${y.name}/${m.name}`)) {
        const relative = `${y.name}/${m.name}/${file}`;
        if (!file_pattern.test(relative) || (period && !relative.startsWith(period + '/'))) continue;
        const output = await target(relative);
        if (!files.has(output)) await fs.unlink(output);
      }
    }
  }
  const downloaded = new Set(object_keys.map(key => key.split('/').at(-1)!.slice(0, -8)));
  return { ...billing_result(root, [...files.values()].reduce((a, b) => a + b, 0), bills), object_key: `datasets2/${name}/`, files: [...files.keys()].sort(), object_keys, ...(accessions ? { accession: accessions, missing_accessions: accessions.filter(a => !downloaded.has(a)) } : {}) };
}
