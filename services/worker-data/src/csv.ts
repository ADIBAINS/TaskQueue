import { parse } from 'csv-parse/sync';
import { strToU8, zipSync } from 'fflate';
import type { csvOptions } from '@taskqueue/shared';

function csvCell(value: string): string {
  // Text starting with a formula marker must stay literal when opened in a spreadsheet.
  const safe = /^[=+@\-\t\r]/.test(value) && !/^-?\d+(?:\.\d+)?$/.test(value) ? "'" + value : value;
  return '"' + safe.replaceAll('"', '""') + '"';
}

export function cleanCsv(input: Buffer, { delimiter, deduplicate }: ReturnType<typeof csvOptions>) {
  let content: string;
  try {
    content = new TextDecoder('utf-8', { fatal: true }).decode(input);
  } catch {
    throw new Error('Save the input as UTF-8, then upload it again');
  }
  if (content.includes('\0')) throw new Error('CSV files must contain plain text');

  let records: string[][];
  try {
    records = parse(content, {
      delimiter,
      trim: true,
      skip_empty_lines: true,
      relax_column_count: true,
      max_record_size: 256 * 1024,
      to: 20002,
    });
  } catch (error) {
    const line = (error as { lines?: number }).lines;
    throw new Error(line ? `Check CSV quoting or record size near line ${line}` : 'Invalid CSV');
  }

  const headers = records.shift()?.map((value) => value.trim());
  if (!headers?.length || headers.length > 200 || headers.some((value) => !value))
    throw new Error('Provide a header row with 1 to 200 named columns');
  if (new Set(headers.map((value) => value.toLowerCase())).size !== headers.length)
    throw new Error('Column names must be unique');
  if (records.length > 20000) throw new Error('Use a CSV with up to 20,000 data records');

  const missing = headers.map(() => 0);
  const invalidRecords: number[] = [];
  const seen = new Set<string>();
  const cleaned = [headers.map(csvCell).join(',')];
  let duplicatesRemoved = 0;
  let blankRecords = 0;
  records.forEach((record, index) => {
    if (record.every((value) => !value.trim())) {
      blankRecords++;
      return;
    }
    if (record.length !== headers.length) {
      invalidRecords.push(index + 2);
      return;
    }
    const row = record.map((value) => value.trim());
    if (deduplicate) {
      const key = JSON.stringify(row);
      if (seen.has(key)) {
        duplicatesRemoved++;
        return;
      }
      seen.add(key);
    }
    row.forEach((value, column) => {
      if (!value) missing[column]!++;
    });
    cleaned.push(row.map(csvCell).join(','));
  });

  const report = {
    recordsRead: records.length,
    recordsWritten: cleaned.length - 1,
    blankRecords,
    duplicatesRemoved,
    invalidRecords,
    columns: headers.map((name, i) => ({ name, missingValues: missing[i] })),
  };
  const output = Buffer.from(
    zipSync({
      'cleaned.csv': strToU8(cleaned.join('\r\n') + '\r\n'),
      'report.json': strToU8(JSON.stringify(report, null, 2)),
    }),
  );
  return { output, report };
}
