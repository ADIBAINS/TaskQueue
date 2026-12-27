import { unzipSync, strFromU8 } from 'fflate';
import { describe, it, expect } from 'vitest';
import { cleanCsv } from '../src/csv';

const uploadId = '0fea79bd-e265-4d58-bfd2-68dc72531dd8';

describe('CSV cleanup', () => {
  it('handles a UTF-8 BOM, quoted delimiters and newlines, duplicates and invalid records', () => {
    const input = Buffer.from(
      '\uFEFFName;Notes;Amount\r\nAda;"one; two\nthree";-2\r\nAda;"one; two\nthree";-2\r\nWrong;width\r\nLin;=4+4;\r\n',
    );
    const { output, report } = cleanCsv(input, { uploadId, delimiter: ';', deduplicate: true });
    expect(report).toMatchObject({
      recordsRead: 4,
      recordsWritten: 2,
      duplicatesRemoved: 1,
      invalidRecords: [4],
      columns: [{ missingValues: 0 }, { missingValues: 0 }, { missingValues: 1 }],
    });
    const files = unzipSync(output);
    expect(strFromU8(files['cleaned.csv']!)).toBe(
      `"Name","Notes","Amount"\r\n"Ada","one; two\nthree","-2"\r\n"Lin","'=4+4",""\r\n`,
    );
    expect(JSON.parse(strFromU8(files['report.json']!))).toEqual(report);
  });

  it('rejects duplicate headers, unclosed quotes, and binary input', () => {
    const options = { uploadId, delimiter: ',' as const, deduplicate: false };
    expect(() => cleanCsv(Buffer.from('Name,name\nAda,Lin'), options)).toThrow('unique');
    expect(() => cleanCsv(Buffer.from('header\n"value'), options)).toThrow('quoting');
    expect(() => cleanCsv(Buffer.from([255, 0]), options)).toThrow('UTF-8');
  });
});
