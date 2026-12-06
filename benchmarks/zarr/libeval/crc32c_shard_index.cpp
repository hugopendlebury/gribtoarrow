// Check a ~15-line software CRC-32C (Castagnoli) against the shard index of a real zarr-python v3
// sharded store (index_location=end, index_codecs = bytes + crc32c): 16 B/inner chunk + 4 B checksum.
// usage: crc32c_shard_index <shard-file> <n_inner_chunks>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <vector>

static uint32_t table[256];
static void init() {
  for (uint32_t i = 0; i < 256; i++) {
    uint32_t c = i;
    for (int k = 0; k < 8; k++) c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
    table[i] = c;
  }
}
static uint32_t crc32c(const uint8_t* p, size_t n) {
  uint32_t c = 0xFFFFFFFFu;
  while (n--) c = table[(c ^ *p++) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

int main(int argc, char** argv) {
  init();
  FILE* f = fopen(argv[1], "rb");
  size_t n = std::strtoul(argv[2], nullptr, 10), idx = 16 * n + 4;
  fseek(f, -(long)idx, SEEK_END);
  std::vector<uint8_t> b(idx);
  if (fread(b.data(), 1, idx, f) != idx) return 2;
  uint32_t stored = b[idx - 4] | b[idx - 3] << 8 | b[idx - 2] << 16 | (uint32_t)b[idx - 1] << 24;
  uint32_t calc = crc32c(b.data(), idx - 4);
  uint64_t off0 = 0, len0 = 0;
  for (int i = 0; i < 8; i++) { off0 |= (uint64_t)b[i] << (8 * i); len0 |= (uint64_t)b[8 + i] << (8 * i); }
  std::printf("index %zu B, stored crc %08x, computed %08x -> %s; chunk0 offset=%llu nbytes=%llu\n", idx, stored,
              calc, stored == calc ? "OK" : "MISMATCH", (unsigned long long)off0, (unsigned long long)len0);
  std::printf("check value crc32c(\"123456789\") = %08x (expect e3069283)\n", crc32c((const uint8_t*)"123456789", 9));
  return stored == calc ? 0 : 1;
}
