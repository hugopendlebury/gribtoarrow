// libzarr evaluation: read arr[0:48, 50, 100] from a local v2 (blosc) or v3 (sharded, zstd) store,
// count store operations / bytes served, print the sum (compare to numpy: 13571.72).
// Build: c++ -std=c++17 -O2 -DLIBZARR_HAS_BLOSC -DLIBZARR_HAS_ZSTD -I<libzarr>/include -I<libzarr>/third_party \
//          libzarr_read.cpp -lblosc -lzstd
#include <libzarr/libzarr.hpp>
#include <libzarr/adapters/filesystem_store.hpp>

#include <iostream>
#include <memory>

class Counting final : public zarr::Store {
 public:
  explicit Counting(std::shared_ptr<zarr::Store> in) : in_(std::move(in)) {}
  std::optional<zarr::Bytes> read(std::string_view k) override {
    auto r = in_->read(k); ++full; if (r) bytes += r->size(); return r; }
  std::optional<zarr::Bytes> read_range(std::string_view k, zarr::ByteRange r) override {
    auto o = in_->read_range(k, r); ++ranges; if (o) bytes += o->size(); return o; }
  void write(std::string_view k, zarr::Bytes v) override { in_->write(k, std::move(v)); }
  bool exists(std::string_view k) override { return in_->exists(k); }
  void erase(std::string_view k) override { in_->erase(k); }
  std::optional<std::uint64_t> size(std::string_view k) override { return in_->size(k); }
  std::vector<std::string> list_prefix(std::string_view p) override { return in_->list_prefix(p); }
  zarr::DirListing list_dir(std::string_view p) override { return in_->list_dir(p); }
  int full = 0, ranges = 0; std::uint64_t bytes = 0;
 private:
  std::shared_ptr<zarr::Store> in_;
};

int main(int argc, char** argv) try {
  auto fs = std::make_shared<zarr::FilesystemStore>(argv[1]);
  auto st = std::make_shared<Counting>(fs);
  auto arr = zarr::Array::open(st, "");
  std::vector<float> out(48);
  arr.read_region({0, 50, 100}, {48, 1, 1}, out.data(), out.size() * sizeof(float));
  double s = 0; for (float f : out) s += f;
  std::cout << "sum=" << s << " full_reads=" << st->full << " range_reads=" << st->ranges
            << " bytes=" << st->bytes << "\n";
} catch (const std::exception& e) { std::cerr << "error: " << e.what() << "\n"; return 1; }
