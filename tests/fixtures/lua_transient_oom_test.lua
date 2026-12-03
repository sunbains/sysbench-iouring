-- A connection whose requests fail for want of memory (a test hook makes
-- them) sees ignorable errors; the run goes on and its later requests work.
function thread_init()
   con = sysbench.sql.driver():connect()
end

function event()
   local result = con:query("SELECT 1")
   assert(result.nrows == 1 and result:fetch_row()[1] == "1")
   result:free()
end

function thread_done()
   con:disconnect()
end
