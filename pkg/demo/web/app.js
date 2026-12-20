import initWasm, { WasmGridEngine } from "./pkg/ag_grid_datafusion_demo.js";

const AG_GRID_VERSION = "37.0.0";
const COMMUNITY_CDN = `https://cdn.jsdelivr.net/npm/ag-grid-community@${AG_GRID_VERSION}/dist/ag-grid-community.min.js`;
const ENTERPRISE_CDN = `https://cdn.jsdelivr.net/npm/ag-grid-enterprise@${AG_GRID_VERSION}/dist/ag-grid-enterprise.min.js`;

const els = {
  gridContainer: document.getElementById("grid-container"),
  modeToggle: document.getElementById("mode-toggle"),
  rowCountSelect: document.getElementById("row-count-select"),
  resetBtn: document.getElementById("reset-btn"),
  toggleInspectorBtn: document.getElementById("toggle-inspector-btn"),
  workspace: document.getElementById("workspace"),
  enterpriseBanner: document.getElementById("enterprise-banner"),
  pivotToggleBtn: document.getElementById("pivot-toggle-btn"),
  advancedFilterBtn: document.getElementById("advanced-filter-btn"),
  statusBadge: document.getElementById("status-badge"),
  statusText: document.getElementById("status-text"),
  metricMode: document.getElementById("metric-mode"),
  metricLatency: document.getElementById("metric-latency"),
  metricBlock: document.getElementById("metric-block"),
  metricTotal: document.getElementById("metric-total"),
  inspectorLatency: document.getElementById("inspector-latency"),
  inspectorGrouping: document.getElementById("inspector-grouping"),
  planModeToggle: document.getElementById("plan-mode-toggle"),
  planRange: document.getElementById("plan-range"),
  inspectorPlan: document.getElementById("inspector-plan"),
  inspectorRequest: document.getElementById("inspector-request"),
  inspectorResponse: document.getElementById("inspector-response"),
};

const state = {
  mode: "community", // "community" | "enterprise"
  rowCount: Number(els.rowCountSelect.value) || 50000,
  pivotEnabled: false,
  advancedFilterEnabled: false,
  planMode: "optimized", // "optimized" | "unoptimized"
  lastLogicalPlan: "",
  lastOptimizedPlan: "",
  engine: null,
  gridApi: null,
  loadedScripts: new Set(),
  distinctCache: new Map(),
};

const fmtInt = new Intl.NumberFormat("en-US");
const fmtCurrency = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  maximumFractionDigits: 2,
});

function setStatus(kind, text) {
  els.statusBadge.className = `status-dot ${kind}`;
  els.statusText.textContent = text;
}

function loadScriptOnce(url) {
  if (state.loadedScripts.has(url)) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = url;
    script.async = true;
    script.onload = () => {
      state.loadedScripts.add(url);
      resolve();
    };
    script.onerror = () => reject(new Error(`Failed to load script: ${url}`));
    document.head.appendChild(script);
  });
}

async function ensureAgGridLoaded(mode) {
  if (mode === "enterprise") {
    await loadScriptOnce(ENTERPRISE_CDN);
  } else {
    // Enterprise bundle also exposes globalThis.agGrid; only fetch community if not already present.
    if (!globalThis.agGrid) {
      await loadScriptOnce(COMMUNITY_CDN);
    }
  }
  if (!globalThis.agGrid || typeof globalThis.agGrid.createGrid !== "function") {
    throw new Error("AG Grid failed to initialize from CDN");
  }
  return globalThis.agGrid;
}

function renderPlan() {
  const text =
    state.planMode === "optimized"
      ? state.lastOptimizedPlan || state.lastLogicalPlan
      : state.lastLogicalPlan || state.lastOptimizedPlan;
  els.inspectorPlan.textContent = text || "Waiting for first query…";
}

function updateInspector(requestObj, result) {
  const { response, logicalPlan, optimizedPlan, executionMs } = result;
  const start = requestObj.startRow ?? 0;
  const returned = response.rowData?.length ?? 0;
  const end = start + returned;
  const total = response.rowCount;

  const latencyStr = `${executionMs.toFixed(2)} ms`;
  const rangeStr =
    total != null
      ? `rows ${fmtInt.format(start)}..${fmtInt.format(end)} of ${fmtInt.format(total)}`
      : `rows ${fmtInt.format(start)}..${fmtInt.format(end)}`;

  els.metricLatency.textContent = latencyStr;
  els.metricBlock.textContent = `${fmtInt.format(start)}..${fmtInt.format(end)}`;
  els.metricTotal.textContent = total != null ? fmtInt.format(total) : "—";

  els.inspectorLatency.textContent = latencyStr;
  const isGrouping =
    Boolean(requestObj.pivotMode) ||
    (requestObj.rowGroupCols?.length ?? 0) > (requestObj.groupKeys?.length ?? 0);
  els.inspectorGrouping.textContent = response.pivotResultFields
    ? "Pivoted"
    : isGrouping
      ? "Grouped"
      : "Leaf";
  els.planRange.textContent = rangeStr;

  state.lastLogicalPlan = logicalPlan || "";
  state.lastOptimizedPlan = optimizedPlan || logicalPlan || "";
  renderPlan();
  els.inspectorRequest.textContent = JSON.stringify(requestObj, null, 2);

  const preview = {
    rowCount: response.rowCount,
    returnedRows: returned,
    ...(response.pivotResultFields !== undefined
      ? { pivotResultFields: response.pivotResultFields }
      : {}),
    ...(response.grandTotalData !== undefined
      ? { grandTotalData: response.grandTotalData }
      : {}),
    rowDataPreview: (response.rowData || []).slice(0, 5),
  };
  els.inspectorResponse.textContent = JSON.stringify(preview, null, 2);
}

async function executeQuery(requestObj) {
  const raw = await state.engine.get_rows(JSON.stringify(requestObj));
  const result = JSON.parse(raw);
  updateInspector(requestObj, result);
  return result;
}

async function fetchDistinctValues(colId) {
  if (state.distinctCache.has(colId)) {
    return state.distinctCache.get(colId);
  }
  const raw = await state.engine.distinct_values(colId);
  const values = JSON.parse(raw).map((v) => (v === null ? null : String(v)));
  state.distinctCache.set(colId, values);
  return values;
}

function makeSetFilterParams(colId) {
  return {
    values: (params) => {
      fetchDistinctValues(colId)
        .then((values) => params.success(values))
        .catch((err) => {
          console.error(`distinct_values(${colId}) failed:`, err);
          params.success([]);
        });
    },
  };
}

function buildColumnDefs(isEnterprise) {
  return [
    {
      field: "id",
      headerName: "ID",
      width: 95,
      filter: "agNumberColumnFilter",
      valueFormatter: (p) => (p.value == null ? "" : fmtInt.format(p.value)),
    },
    {
      field: "region",
      headerName: "Region",
      minWidth: 140,
      enableRowGroup: isEnterprise,
      enablePivot: isEnterprise,
      rowGroup: isEnterprise,
      hide: isEnterprise,
      filter: isEnterprise ? "agSetColumnFilter" : "agTextColumnFilter",
      filterParams: isEnterprise ? makeSetFilterParams("region") : undefined,
    },
    {
      field: "country",
      headerName: "Country",
      minWidth: 150,
      enableRowGroup: isEnterprise,
      enablePivot: isEnterprise,
      rowGroup: isEnterprise,
      hide: isEnterprise,
      filter: isEnterprise ? "agSetColumnFilter" : "agTextColumnFilter",
      filterParams: isEnterprise ? makeSetFilterParams("country") : undefined,
    },
    {
      field: "category",
      headerName: "Category",
      minWidth: 145,
      enableRowGroup: isEnterprise,
      enablePivot: isEnterprise,
      pivot: isEnterprise && state.pivotEnabled,
      filter: isEnterprise ? "agSetColumnFilter" : "agTextColumnFilter",
      filterParams: isEnterprise ? makeSetFilterParams("category") : undefined,
    },
    {
      field: "product_name",
      headerName: "Product",
      minWidth: 175,
      enableRowGroup: isEnterprise,
      enablePivot: isEnterprise,
      filter: isEnterprise ? "agSetColumnFilter" : "agTextColumnFilter",
      filterParams: isEnterprise ? makeSetFilterParams("product_name") : undefined,
    },
    {
      field: "customer",
      headerName: "Customer",
      minWidth: 190,
      filter: "agTextColumnFilter",
      valueFormatter: (p) => {
        if (p.node?.group) return "";
        if (p.value === null || p.value === undefined) return "∅ (null)";
        if (p.value === "") return '"" (blank)';
        return p.value;
      },
    },
    {
      field: "deal_date",
      headerName: "Deal Date",
      minWidth: 125,
      filter: "agDateColumnFilter",
    },
    {
      field: "units",
      headerName: "Units",
      minWidth: 110,
      type: "numericColumn",
      filter: "agNumberColumnFilter",
      aggFunc: isEnterprise ? "sum" : undefined,
      enableValue: isEnterprise,
      valueFormatter: (p) => (p.value == null ? "" : fmtInt.format(Math.round(p.value))),
    },
    {
      field: "revenue",
      headerName: "Revenue ($)",
      minWidth: 140,
      type: "numericColumn",
      filter: "agNumberColumnFilter",
      aggFunc: isEnterprise ? "sum" : undefined,
      enableValue: isEnterprise,
      valueFormatter: (p) => (p.value == null ? "" : fmtCurrency.format(p.value)),
    },
    {
      field: "margin_pct",
      headerName: "Margin %",
      minWidth: 115,
      type: "numericColumn",
      filter: "agNumberColumnFilter",
      aggFunc: isEnterprise ? "avg" : undefined,
      enableValue: isEnterprise,
      valueFormatter: (p) => (p.value == null ? "" : `${Number(p.value).toFixed(1)}%`),
    },
    {
      field: "enterprise",
      headerName: "Enterprise",
      minWidth: 110,
      enablePivot: isEnterprise,
      filter: isEnterprise ? "agSetColumnFilter" : "agTextColumnFilter",
      filterParams: isEnterprise ? makeSetFilterParams("enterprise") : undefined,
      valueFormatter: (p) => (p.value == null ? "" : p.value ? "Yes" : "No"),
    },
  ];
}

function buildTheme(agGrid) {
  if (agGrid.themeQuartz && agGrid.colorSchemeDarkBlue) {
    return agGrid.themeQuartz.withPart(agGrid.colorSchemeDarkBlue);
  }
  return undefined;
}

function destroyGrid() {
  if (state.gridApi) {
    state.gridApi.destroy();
    state.gridApi = null;
  }
  els.gridContainer.innerHTML = "";
}

async function mountGrid() {
  const isEnterprise = state.mode === "enterprise";
  els.enterpriseBanner.classList.toggle("hidden", !isEnterprise);
  els.metricMode.textContent = isEnterprise
    ? "Enterprise Server-Side Row Model"
    : "Community Infinite Row Model";

  setStatus("loading", `Loading AG Grid (${state.mode})…`);
  destroyGrid();

  const agGrid = await ensureAgGridLoaded(state.mode);
  const theme = buildTheme(agGrid);

  const commonOptions = {
    theme,
    columnDefs: buildColumnDefs(isEnterprise),
    defaultColDef: {
      flex: 1,
      minWidth: 100,
      sortable: true,
      resizable: true,
      filter: true,
      floatingFilter: true,
    },
    getRowId: (params) => params.data.__row_id,
    rowSelection: {
      mode: "multiRow",
      checkboxes: false,
      headerCheckbox: false,
      enableClickSelection: true,
    },
    cacheBlockSize: 100,
    maxBlocksInCache: 20,
    animateRows: false,
  };

  if (isEnterprise) {
    els.pivotToggleBtn.classList.toggle("active", state.pivotEnabled);
    els.advancedFilterBtn.classList.toggle("active", state.advancedFilterEnabled);

    const gridOptions = {
      ...commonOptions,
      rowModelType: "serverSide",
      rowGroupPanelShow: "always",
      pivotPanelShow: "onlyWhenPivoting",
      pivotMode: state.pivotEnabled,
      grandTotalRow: "pinnedBottom",
      enableAdvancedFilter: state.advancedFilterEnabled,
      autoGroupColumnDef: {
        headerName: "Group",
        minWidth: 230,
        sortable: true,
      },
      sideBar: {
        toolPanels: ["columns", "filters"],
        defaultToolPanel: "",
      },
      serverSideDatasource: {
        getRows: async (params) => {
          try {
            const requestObj = {
              ...params.request,
              needsGrandTotal: Boolean(params.needsGrandTotal),
            };
            const result = await executeQuery(requestObj);
            const successParams = {
              rowData: result.response.rowData,
              rowCount: result.response.rowCount,
            };
            if (result.response.pivotResultFields !== undefined) {
              successParams.pivotResultFields = result.response.pivotResultFields;
            }
            if (result.response.grandTotalData !== undefined) {
              successParams.grandTotalData = result.response.grandTotalData;
            }
            params.success(successParams);
          } catch (err) {
            console.error("SSRM getRows error:", err);
            setStatus("error", String(err));
            params.fail();
          }
        },
      },
    };
    state.gridApi = agGrid.createGrid(els.gridContainer, gridOptions);
  } else {
    const gridOptions = {
      ...commonOptions,
      rowModelType: "infinite",
      infiniteInitialRowCount: 100,
      datasource: {
        getRows: async (params) => {
          const requestObj = {
            startRow: params.startRow,
            endRow: params.endRow,
            sortModel: params.sortModel || [],
            filterModel: params.filterModel || {},
          };
          try {
            const result = await executeQuery(requestObj);
            params.successCallback(
              result.response.rowData,
              result.response.rowCount ?? -1
            );
          } catch (err) {
            console.error("Infinite getRows error:", err);
            setStatus("error", String(err));
            params.failCallback();
          }
        },
      },
    };
    state.gridApi = agGrid.createGrid(els.gridContainer, gridOptions);
  }

  setStatus(
    "ready",
    `Ready · ${fmtInt.format(state.engine.row_count)} orders joined across 4 Arrow tables (orders ⋈ customers ⋈ products ⋈ regions)`
  );
}

async function buildDataset(rowCount) {
  setStatus(
    "loading",
    `Generating ${fmtInt.format(rowCount)} orders across 4 normalized Arrow tables in WASM…`
  );
  // Yield a frame so the loading state renders before synchronous dataset generation.
  await new Promise((r) => requestAnimationFrame(r));

  const t0 = performance.now();
  if (state.engine) {
    state.engine.free();
    state.engine = null;
  }
  state.distinctCache.clear();
  state.engine = new WasmGridEngine(rowCount);
  state.rowCount = state.engine.row_count;
  const genMs = performance.now() - t0;

  await mountGrid();
  setStatus(
    "ready",
    `Ready · ${fmtInt.format(state.rowCount)} orders (orders ⋈ customers ⋈ products ⋈ regions) generated in ${genMs.toFixed(0)} ms`
  );
}

function wireEvents() {
  els.modeToggle.addEventListener("click", async (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn || btn.dataset.mode === state.mode) return;

    state.mode = btn.dataset.mode;
    for (const b of els.modeToggle.querySelectorAll(".seg-btn")) {
      b.classList.toggle("active", b === btn);
    }
    try {
      await mountGrid();
    } catch (err) {
      console.error(err);
      setStatus("error", String(err));
    }
  });

  els.rowCountSelect.addEventListener("change", async () => {
    const nextCount = Number(els.rowCountSelect.value);
    if (!nextCount || nextCount === state.rowCount) return;
    try {
      await buildDataset(nextCount);
    } catch (err) {
      console.error(err);
      setStatus("error", String(err));
    }
  });

  els.pivotToggleBtn.addEventListener("click", () => {
    if (!state.gridApi || state.mode !== "enterprise") return;
    state.pivotEnabled = !state.pivotEnabled;
    els.pivotToggleBtn.classList.toggle("active", state.pivotEnabled);
    state.gridApi.setGridOption("pivotMode", state.pivotEnabled);
    state.gridApi.applyColumnState({
      state: [
        { colId: "category", pivot: state.pivotEnabled },
      ],
    });
  });

  els.advancedFilterBtn.addEventListener("click", () => {
    if (!state.gridApi || state.mode !== "enterprise") return;
    state.advancedFilterEnabled = !state.advancedFilterEnabled;
    els.advancedFilterBtn.classList.toggle("active", state.advancedFilterEnabled);
    state.gridApi.setGridOption("enableAdvancedFilter", state.advancedFilterEnabled);
  });

  els.resetBtn.addEventListener("click", () => {
    if (!state.gridApi) return;
    state.gridApi.setFilterModel(null);
    state.gridApi.applyColumnState({ defaultState: { sort: null } });
    if (state.mode === "enterprise") {
      state.pivotEnabled = false;
      state.advancedFilterEnabled = false;
      mountGrid().catch((err) => setStatus("error", String(err)));
    }
  });

  els.toggleInspectorBtn.addEventListener("click", () => {
    const collapsed = els.workspace.classList.toggle("inspector-collapsed");
    els.toggleInspectorBtn.textContent = collapsed ? "Show Inspector" : "Hide Inspector";
  });

  els.planModeToggle.addEventListener("click", (e) => {
    const btn = e.target.closest(".plan-toggle-btn");
    if (!btn || btn.dataset.planMode === state.planMode) return;
    state.planMode = btn.dataset.planMode;
    for (const b of els.planModeToggle.querySelectorAll(".plan-toggle-btn")) {
      b.classList.toggle("active", b === btn);
    }
    renderPlan();
  });

  document.querySelector(".inspector-tabs").addEventListener("click", (e) => {
    const btn = e.target.closest(".tab-btn");
    if (!btn) return;
    const tab = btn.dataset.tab;
    for (const b of document.querySelectorAll(".tab-btn")) {
      b.classList.toggle("active", b === btn);
    }
    for (const p of document.querySelectorAll(".tab-panel")) {
      p.classList.toggle("active", p.dataset.panel === tab);
    }
  });
}

async function main() {
  wireEvents();
  try {
    setStatus("loading", "Loading DataFusion WASM module…");
    await initWasm();
    await buildDataset(state.rowCount);
  } catch (err) {
    console.error("Demo initialization failed:", err);
    setStatus("error", `Initialization failed: ${err.message || err}`);
  }
}

main();
