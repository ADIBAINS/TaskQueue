import { describe, expect, it } from 'vitest';
import { webhookTarget } from '../src/webhook-policy.js';
describe('webhook destination policy', () => {
  it('allows paths only on explicitly trusted HTTPS origins', () => {
    expect(
      webhookTarget('https://hooks.example.com/jobs', ' https://hooks.example.com ').pathname,
    ).toBe('/jobs');
  });
  it.each([
    'http://hooks.example.com',
    'https://hooks.example.com.evil.test',
    'https://user:pass@hooks.example.com',
    'http://169.254.169.254/latest',
    'file:///etc/passwd',
    'bad url',
  ])('rejects %s', (url) => {
    expect(() => webhookTarget(url, 'https://hooks.example.com')).toThrow();
  });
  it('defaults to no outbound access', () =>
    expect(() => webhookTarget('https://hooks.example.com', '')).toThrow());
});
