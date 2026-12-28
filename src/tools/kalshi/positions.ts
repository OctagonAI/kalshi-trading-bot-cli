import type { KalshiPosition } from './types.js';
import { callKalshiApi } from './api.js';
import { logger } from '../../utils/logger.js';

export const MAX_POSITION_PAGES = 20;

export interface PositionsPageResult {
  market_positions: KalshiPosition[];
  event_positions: Record<string, unknown>[];
  cursor: string;
  truncated: boolean;
}

/**
 * Every position and event position on the account across paginated responses,
 * plus cursor/truncation metadata when the page cap is hit.
 *
 * GET /portfolio/positions pages by event (limit defaults to 100) and returns
 * a cursor alongside both `market_positions` and `event_positions`, so a single
 * un-cursored call silently drops positions after the first page.
 */
export async function fetchAllPositionsResult(
  params: Record<string, string | number | boolean | undefined> = {},
  maxPages = MAX_POSITION_PAGES,
): Promise<PositionsPageResult> {
  const marketPositions: KalshiPosition[] = [];
  const eventPositions: Record<string, unknown>[] = [];
  let cursor = '';
  let page = 0;

  while (page < maxPages) {
    const response = await callKalshiApi('GET', '/portfolio/positions', {
      params: cursor ? { limit: 1000, ...params, cursor } : { limit: 1000, ...params },
    });

    const pageMarkets = response.market_positions as KalshiPosition[] | undefined;
    const pageEvents = response.event_positions as Record<string, unknown>[] | undefined;

    if (pageEvents && pageEvents.length > 0) {
      eventPositions.push(...pageEvents);
    }
    if (pageMarkets && pageMarkets.length > 0) {
      marketPositions.push(...pageMarkets);
    }
    if ((!pageMarkets || pageMarkets.length === 0) && (!pageEvents || pageEvents.length === 0)) {
      cursor = '';
      break;
    }

    cursor = typeof response.cursor === 'string' ? response.cursor : '';
    page++;
    if (!cursor) break;
  }

  const truncated = Boolean(cursor) && page >= maxPages;
  if (truncated) {
    logger.warn(
      `[Kalshi API] /portfolio/positions truncated at the ${maxPages}-page cap with more pages available (${marketPositions.length} market_positions, ${eventPositions.length} event_positions so far)`,
    );
  }

  return {
    market_positions: marketPositions,
    event_positions: eventPositions,
    cursor,
    truncated,
  };
}

/**
 * Every market position on the account, across all pages.
 *
 * Callers that only need the market-level book (review, CLI views, live
 * bankroll sizing) keep the flat array shape and intentional partial-result
 * behavior when the page cap is hit.
 */
export async function fetchAllPositions(
  params: Record<string, string | number | boolean | undefined> = {},
): Promise<KalshiPosition[]> {
  const result = await fetchAllPositionsResult(params);
  return result.market_positions;
}

/**
 * Net contracts held in a market: positive is YES, negative is NO.
 *
 * GET /portfolio/positions now sends only `position_fp`, a fixed-point string
 * ("10.00"). Reading the legacy `position` alone gives 0 for every row, so
 * open positions look closed. Falls back to `position` for environments that
 * still send it.
 */
export function netPosition(p: Pick<KalshiPosition, 'position' | 'position_fp'>): number {
  const n = parseFloat(String(p.position_fp ?? p.position ?? '0'));
  return Number.isFinite(n) ? n : 0;
}

/**
 * The side and size held in a market, or null when flat. Size keeps fractional
 * contracts: Kalshi counts in 0.01 steps, and rounding would show a 0.40
 * position as ×0 and size a close of a 0.60 position at 1 contract.
 */
export function heldPosition(
  p: Pick<KalshiPosition, 'position' | 'position_fp'>,
): { direction: 'yes' | 'no'; size: number } | null {
  const net = netPosition(p);
  if (net === 0) return null;
  return { direction: net > 0 ? 'yes' : 'no', size: Math.abs(net) };
}
