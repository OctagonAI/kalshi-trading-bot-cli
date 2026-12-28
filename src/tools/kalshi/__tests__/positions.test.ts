import { describe, expect, test, mock, spyOn } from 'bun:test';
import {
  heldPosition,
  netPosition,
  fetchAllPositions,
  fetchAllPositionsResult,
  MAX_POSITION_PAGES,
} from '../positions.js';
import { getPositions } from '../portfolio.js';
import { getToolRegistry } from '../../registry.js';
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

  test('returns partial market_positions array when page cap is hit', async () => {
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      const pageNum = opts?.params?.cursor ? Number(String(opts.params.cursor).replace('page-', '')) : 1;
      return {
        market_positions: [{ ticker: `KX-P${pageNum}`, position_fp: '1.00' }],
        event_positions: [{ event_ticker: `KX-E${pageNum}`, event_exposure_dollars: '1.00' }],
        cursor: `page-${pageNum + 1}`,
      } as any;
    });

    try {
      const positions = await fetchAllPositions();
      expect(positions).toHaveLength(MAX_POSITION_PAGES);
      expect(positions[0].ticker).toBe('KX-P1');
      expect(positions[MAX_POSITION_PAGES - 1].ticker).toBe(`KX-P${MAX_POSITION_PAGES}`);
    } finally {
      spy.mockRestore();
    }
  });
});

describe('fetchAllPositionsResult', () => {
  test('collects market_positions and event_positions across pages with complete metadata', async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      calls.push(opts?.params);
      if (!opts?.params?.cursor) {
        return {
          market_positions: [{ ticker: 'KX-PAGE1', position_fp: '2.00' }],
          event_positions: [{ event_ticker: 'KX-EV1', total_cost_dollars: '1.00' }],
          cursor: 'page-2',
        } as any;
      }
      return {
        market_positions: [{ ticker: 'KX-PAGE2', position_fp: '-1.00' }],
        event_positions: [{ event_ticker: 'KX-EV2', total_cost_dollars: '0.50' }],
        cursor: '',
      } as any;
    });

    try {
      const result = await fetchAllPositionsResult();
      expect(result).toEqual({
        market_positions: [
          { ticker: 'KX-PAGE1', position_fp: '2.00' },
          { ticker: 'KX-PAGE2', position_fp: '-1.00' },
        ] as any,
        event_positions: [
          { event_ticker: 'KX-EV1', total_cost_dollars: '1.00' },
          { event_ticker: 'KX-EV2', total_cost_dollars: '0.50' },
        ],
        cursor: '',
        truncated: false,
      });
      expect(calls).toHaveLength(2);
    } finally {
      spy.mockRestore();
    }
  });

  test('continues past a page that has only event_positions', async () => {
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      if (!opts?.params?.cursor) {
        return {
          market_positions: [],
          event_positions: [{ event_ticker: 'KX-EV1' }],
          cursor: 'page-2',
        } as any;
      }
      return {
        market_positions: [{ ticker: 'KX-PAGE2', position_fp: '3.00' }],
        event_positions: [{ event_ticker: 'KX-EV2' }],
        cursor: '',
      } as any;
    });

    try {
      const result = await fetchAllPositionsResult();
      expect(result.market_positions.map((p) => p.ticker)).toEqual(['KX-PAGE2']);
      expect(result.event_positions).toEqual([{ event_ticker: 'KX-EV1' }, { event_ticker: 'KX-EV2' }]);
      expect(result.truncated).toBe(false);
    } finally {
      spy.mockRestore();
    }
  });

  test('exposes cursor and truncated=true when page cap is hit with remaining cursor', async () => {
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      const pageNum = opts?.params?.cursor ? Number(String(opts.params.cursor).replace('page-', '')) : 1;
      return {
        market_positions: [{ ticker: `KX-P${pageNum}`, position_fp: '1.00' }],
        event_positions: [{ event_ticker: `KX-E${pageNum}` }],
        cursor: `page-${pageNum + 1}`,
      } as any;
    });

    try {
      const result = await fetchAllPositionsResult({}, 3);
      expect(result.market_positions.map((p) => p.ticker)).toEqual(['KX-P1', 'KX-P2', 'KX-P3']);
      expect(result.event_positions).toEqual([
        { event_ticker: 'KX-E1' },
        { event_ticker: 'KX-E2' },
        { event_ticker: 'KX-E3' },
      ]);
      expect(result.cursor).toBe('page-4');
      expect(result.truncated).toBe(true);
    } finally {
      spy.mockRestore();
    }
  });
});

describe('position tools preserve event_positions and truncation metadata', () => {
  test('get_positions returns market_positions, event_positions, cursor, and truncated', async () => {
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path !== '/portfolio/positions') throw new Error(`unexpected path ${path}`);
      const pageNum = opts?.params?.cursor ? Number(String(opts.params.cursor).replace('page-', '')) : 1;
      return {
        market_positions: [{ ticker: `KX-P${pageNum}`, position_fp: '1.00' }],
        event_positions: [{ event_ticker: `KX-E${pageNum}` }],
        cursor: `page-${pageNum + 1}`,
      } as any;
    });

    try {
      const raw = await getPositions.invoke({});
      const parsed = JSON.parse(raw);
      expect(parsed.data.market_positions).toHaveLength(MAX_POSITION_PAGES);
      expect(parsed.data.event_positions).toHaveLength(MAX_POSITION_PAGES);
      expect(parsed.data.cursor).toBe(`page-${MAX_POSITION_PAGES + 1}`);
      expect(parsed.data.truncated).toBe(true);
    } finally {
      spy.mockRestore();
    }
  });

  test('portfolio_overview returns event_positions, cursor, and truncated under positions', async () => {
    const spy = spyOn(kalshiApi, 'callKalshiApi').mockImplementation(async (_method, path, opts) => {
      if (path === '/portfolio/balance') {
        return { balance: 10000, portfolio_value: 12000 } as any;
      }
      if (path === '/portfolio/positions') {
        if (!opts?.params?.cursor) {
          return {
            market_positions: [{ ticker: 'KX-P1', position_fp: '2.00' }],
            event_positions: [{ event_ticker: 'KX-E1' }],
            cursor: 'page-2',
          } as any;
        }
        return {
          market_positions: [{ ticker: 'KX-P2', position_fp: '-1.00' }],
          event_positions: [{ event_ticker: 'KX-E2' }],
          cursor: '',
        } as any;
      }
      throw new Error(`unexpected path ${path}`);
    });

    try {
      const entry = getToolRegistry('claude-sonnet-4-20250514').find((t) => t.name === 'portfolio_overview');
      expect(entry).toBeDefined();
      const raw = await entry!.tool.invoke({});
      const parsed = JSON.parse(raw);
      expect(parsed.data.balance).toEqual({ balance: 10000, portfolio_value: 12000 });
      expect(parsed.data.positions).toEqual({
        market_positions: [
          { ticker: 'KX-P1', position_fp: '2.00' },
          { ticker: 'KX-P2', position_fp: '-1.00' },
        ],
        event_positions: [{ event_ticker: 'KX-E1' }, { event_ticker: 'KX-E2' }],
        cursor: '',
        truncated: false,
      });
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
