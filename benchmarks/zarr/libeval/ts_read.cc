// Minimal TensorStore C++ reader: open a Zarr (v2 or v3) array from a JSON spec and
// read arr[t0:t1, 50, 100] (float32), printing count and sum.
// Usage: ts_read '<json-spec>' <t0> <t1>
#include <iostream>
#include <nlohmann/json.hpp>
#include "tensorstore/array.h"
#include "tensorstore/index_space/dim_expression.h"
#include "tensorstore/open.h"
#include "tensorstore/tensorstore.h"

int main(int argc, char** argv) {
  if (argc < 4) return 2;
  auto spec = nlohmann::json::parse(argv[1]);
  long t0 = std::stol(argv[2]), t1 = std::stol(argv[3]);
  auto store = tensorstore::Open(spec, tensorstore::OpenMode::open,
                                 tensorstore::ReadWriteMode::read).result();
  if (!store.ok()) { std::cerr << store.status() << "\n"; return 1; }
  std::cout << "rank " << store->rank() << " dtype " << store->dtype() << "\n";
  using ::tensorstore::Dims;
  auto slice = *store | Dims(0).HalfOpenInterval(t0, t1) | Dims(1, 2).IndexSlice({50, 100});
  auto arr = tensorstore::Read<tensorstore::zero_origin>(slice).result();
  if (!arr.ok()) { std::cerr << arr.status() << "\n"; return 1; }
  auto a = tensorstore::StaticDataTypeCast<float, tensorstore::unchecked>(*arr);
  double s = 0;
  for (long i = 0; i < a.num_elements(); ++i) s += a.data()[i];
  std::cout << "n=" << a.num_elements() << " sum=" << s << "\n";
}
