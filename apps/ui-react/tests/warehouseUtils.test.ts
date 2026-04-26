import { describe, expect, it } from "vitest";

import {
  parseWarehouseState,
  rowsToCsv,
  warehouseStateToSearch,
} from "../src/tabs/warehouseUtils";

describe("warehouseUtils", () => {
  it("parses and serializes warehouse query state", () => {
    const state = parseWarehouseState(
      "?page=warehouse&wh_pipeline=security_shareholder&wh_view=evidence&wh_date=2026-04-22&wh_sort=changed_at&wh_sort_dir=desc&wh_limit=250&wh_offset=500",
      "fallback",
    );

    expect(state.pipelineCode).toBe("security_shareholder");
    expect(state.view).toBe("evidence");
    expect(state.selectedDate).toBe("2026-04-22");
    expect(state.pageSize).toBe(250);
    expect(state.offset).toBe(500);
    expect(warehouseStateToSearch(state)).toContain("page=warehouse");
    expect(warehouseStateToSearch(state)).toContain("wh_view=evidence");
  });

  it("falls back on invalid view and sort direction", () => {
    const state = parseWarehouseState("?wh_view=nope&wh_sort_dir=sideways&wh_limit=999999", "security_shareholder");

    expect(state.view).toBe("securities");
    expect(state.sortDir).toBe("asc");
    expect(state.pageSize).toBe(5000);
  });

  it("exports nested values as csv-safe json", () => {
    const csv = rowsToCsv([
      {
        ticker: "AAPL",
        changed_fields: [{ column: "shares_outstanding_raw", ingestion: null, review: 10 }],
      },
    ], ["ticker", "changed_fields"]);

    expect(csv).toContain("ticker,changed_fields");
    expect(csv).toContain("\"[{\"\"column\"\":\"\"shares_outstanding_raw\"");
  });
});
