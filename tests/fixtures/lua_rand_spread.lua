-- Draws 200,000 keys over 10M rows from each of sysbench's key generators
-- and checks the share of keys <= k and the distinct-key count against the
-- formulas: P(key <= k) = (k/N)^(ln(1-h)/ln h) for pareto (h = 0.2),
-- sqrt(k/N) for zipfian, k/N for uniform.  The same table is checked in
-- sql-rust's perf rig (src/server/tests/perf_test.rs,
-- script_keys_follow_sysbench_distributions): a change to either generator
-- that is not made to both fails one of the two.
sysbench.cmdline.options = {
   spread = {"Distribution under test", "uniform"}
}

local ROWS = 10000000
local DRAWS = 200000
local TOP = {1, 10, 100, 4096, 100000, 1000000}
local EXPECTED = {
   uniform = {{0.0000001, 0.000001, 0.00001, 0.00041, 0.01, 0.1}, 198013},
   pareto = {{0.107022, 0.147271, 0.202659, 0.339089, 0.528088, 0.726697}, 125057},
   zipfian = {{0.000316, 0.001, 0.003162, 0.020239, 0.1, 0.316228}, 194469},
}

local function check(label, expected, draw)
   local below = {0, 0, 0, 0, 0, 0}
   local seen = {}
   local distinct = 0
   for _ = 1, DRAWS do
      local key = draw(1, ROWS)
      if key < 1 or key > ROWS or key ~= math.floor(key) then
         error(string.format("%s: key %s outside 1..%d", label, tostring(key), ROWS))
      end
      if not seen[key] then
         seen[key] = true
         distinct = distinct + 1
      end
      for i = 1, #TOP do
         if key <= TOP[i] then below[i] = below[i] + 1 end
      end
   end
   for i = 1, #TOP do
      local share = below[i] / DRAWS
      -- Five binomial standard deviations at p = 1/2 for 200,000 draws.
      if math.abs(share - expected[1][i]) > 0.0056 then
         error(string.format("%s: %f of keys <= %d, formula %f",
                             label, share, TOP[i], expected[1][i]))
      end
   end
   if expected[2] and math.abs(distinct - expected[2]) > expected[2] * 0.01 then
      error(string.format("%s: %d distinct keys, formula %d",
                          label, distinct, expected[2]))
   end
end

function event()
   local spread = sysbench.opt.spread
   if spread == "pareto_h_half" then
      -- --rand-pareto-h=0.5 makes the power 1: pareto draws are uniform,
      -- whichever entry draws them.
      local uniform = {EXPECTED.uniform[1], nil}
      check("sysbench.rand.pareto h=0.5", uniform, sysbench.rand.pareto)
      check("sb_rand_pareto h=0.5", uniform, sb_rand_pareto)
      return
   end
   local expected = EXPECTED[spread]
   check("sysbench.rand.default " .. spread, expected, sysbench.rand.default)
   if spread == "pareto" then
      check("sysbench.rand.pareto", expected, sysbench.rand.pareto)
      check("sb_rand_pareto", expected, sb_rand_pareto)
   elseif spread == "zipfian" then
      check("sysbench.rand.zipfian", expected, sysbench.rand.zipfian)
      check("sb_rand_zipfian", expected, sb_rand_zipfian)
   else
      check("sysbench.rand.uniform", expected, sysbench.rand.uniform)
      check("sb_rand_uniform", expected, sb_rand_uniform)
   end
end
