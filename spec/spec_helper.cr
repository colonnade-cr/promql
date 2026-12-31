require "spec"
require "../src/queryflow-promql"

def with_checked_pool(& : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(max_cache_bytes: 0_i64)
  begin
    yield pool
  ensure
    pool.used_bytes.should eq(0_i64)
  end
end
