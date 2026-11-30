import { afterEach, describe, expect, it } from 'bun:test';
import { keenableWebSearch } from '../keenable.js';
import { resolveWebSearchProvider } from '../index.js';

const realFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = realFetch;
});

describe('resolveWebSearchProvider', () => {
  it('prefers Keenable when its key is set', () => {
    expect(resolveWebSearchProvider({ KEENABLE_API_KEY: 'k', TAVILY_API_KEY: 't' })).toBe('keenable');
  });

  it('falls back to Tavily when only TAVILY_API_KEY is set', () => {
    expect(resolveWebSearchProvider({ TAVILY_API_KEY: 't' })).toBe('tavily');
  });

  it('returns null with no keys, treating empty strings as unset', () => {
    expect(resolveWebSearchProvider({ KEENABLE_API_KEY: '', TAVILY_API_KEY: '' })).toBeNull();
  });
});

describe('keenableWebSearch', () => {
  it('sends the key header and returns results with source URLs', async () => {
    let seenUrl = '';
    let seenInit: RequestInit = {};
    globalThis.fetch = (async (url: string, init: RequestInit) => {
      seenUrl = url;
      seenInit = init;
      return Response.json({
        results: [{ title: 'Fed holds rates', url: 'https://example.com/fed', snippet: 'The Fed held…' }],
      });
    }) as unknown as typeof fetch;

    const out = JSON.parse(await keenableWebSearch('fed decision', 'k-key'));

    expect(seenUrl).toBe('https://api.keenable.ai/v1/search');
    expect((seenInit.headers as Record<string, string>)['X-API-Key']).toBe('k-key');
    expect(JSON.parse(String(seenInit.body))).toEqual({ query: 'fed decision', mode: 'realtime', max_results: 5 });
    expect(out.sourceUrls).toEqual(['https://example.com/fed']);
    expect(out.data.results[0]).toEqual({ title: 'Fed holds rates', url: 'https://example.com/fed', content: 'The Fed held…' });
  });

  it('throws on HTTP errors', async () => {
    globalThis.fetch = (async () => new Response('bad key', { status: 401 })) as unknown as typeof fetch;

    await expect(keenableWebSearch('q', 'bad')).rejects.toThrow('HTTP 401: bad key');
  });
});
