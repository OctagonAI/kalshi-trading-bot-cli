import { describe, expect, test, mock, spyOn } from 'bun:test';
import { heldPosition, netPosition, fetchAllPositions } from '../positions.js';
import * as kalshiApi from '../api.js';
import * as dbModule from '../../../db/index.js';
import { createDb } from '../../../db/index.js';
import { reviewPortfolio } from '../../../commands/review.js';

describe('netPosition', () => {
  test('reads the fixed-point string production sends', () => {
    expect(netPosition({ position_fp: '10.00' })).toBe(10);
    expect(netPosition({ position_fp: '-3.00' })).toBe(-3);
    expect(netPosition({ position_fp: '0.00' })).toBe(0);
  });

  test('prefers position_fp over the legacy field', () => {
    expect(netPosition({ position_fp: '8.00', position: 0 })).toBe(8);
  });

  test('falls back to the legacy integer when position_fp is absent', () => {
    expect(netPosition({ position: 5 })).toBe(5);
    expect(netPosition({ position: -2 })).toBe(-2);
  });

  test('neither field, or an unparseable one, reads as no position', () => {
    expect(netPosition({})).toBe(0);
    expect(netPosition({ position_fp: 'n/a' })).toBe(0);
  });
});

describe('heldPosition', () => {
  test('keeps fractional sizes instead of rounding them away', () => {
    expect(heldPosition({ position_fp: '0.40' })).toEqual({ direction: 'yes', size: 0.4 });
    expect(heldPosition({ position_fp: '-0.60' })).toEqual({ direction: 'no', size: 0.6 });
    expect(heldPosition({ position_fp: '2.50' })).toEqual({ direction: 'yes', size: 2.5 });
  });

  test('whole positions read as before', () => {
    expect(heldPosition({ position_fp: '3.00' })).toEqual({ direction: 'yes', size: 3 });
    expect(heldPosition({ position: -2 })).toEqual({ direction: 'no', size: 2 });
  });

  test('a flat market holds nothing', () => {
    expect(heldPosition({ position_fp: '0.00' })).toBeNull();
    expect(heldPosition({})).toBeNull();
  });
});

describe('fetchAllPositions', () => {
  test('follows the response cursor across pages', async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      calls.push(opts?.params);
      if (!opts?.params?.cursor) {
        return {
          market_positions: [{ ticker: 'KX-PAGE1', position_fp: '2.00' }],
          cursor: 'page-2',
        } as any;
      }
      return {
        market_positions: [{ ticker: 'KX-PAGE2', position_fp: '-1.00' }],
        cursor: '',
      } as any;
    });

    try {
      const positions = await fetchAllPositions();
      expect(positions.map((p) => p.ticker)).toEqual(['KX-PAGE1', 'KX-PAGE2']);
      expect(calls).toHaveLength(2);
      expect(calls[0]).toMatchObject({ limit: 1000 });
      expect(calls[1]).toMatchObject({ limit: 1000, cursor: 'page-2' });
    } finally {
      spy.mockRestore();
    }
  });
});

describe('reviewPortfolio pagination', () => {
  test('reviews positions on every page, not just the first', async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = mock(async (input: string | URL | Request) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/portfolio/positions')) {
        const cursor = new URL(url).searchParams.get('cursor');
        const body = cursor === 'page-2'
          ? { market_positions: [{ ticker: 'KX-PAGE2', event_ticker: 'KX', position_fp: '-1.00' }], cursor: '' }
          : {
              market_positions: [{ ticker: 'KX-PAGE1', event_ticker: 'KX', position_fp: '2.00' }],
              cursor: 'page-2',
            };
        return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
      }
      return new Response(JSON.stringify({ error: { code: 'not_found' } }), {
        status: 404,
        headers: { 'Content-Type': 'application/json' },
      });
    }) as unknown as typeof fetch;

    const db = createDb(':memory:');
    const dbSpy = spyOn(dbModule, 'getDb').mockReturnValue(db);
    try {
      const reviews = await reviewPortfolio();
      expect(reviews.map((r) => r.ticker)).toEqual(['KX-PAGE1', 'KX-PAGE2']);
    } finally {
      dbSpy.mockRestore();
      globalThis.fetch = originalFetch;
    }
  });
});
