/* Verify that c-blosc2 reads a blosc1-format chunk as written by numcodecs / ARCO:
 *   - blosc2_decompress / blosc1_decompress full decode
 *   - blosc1_getitem / blosc2_getitem partial decode vs slices of the full decode (memcmp)
 *   - header fields: nbytes, blocksize, typesize, nblocks, block-offset table size
 * usage: blosc2_chunk <chunk-file> [item_start item_count ...]
 * build: cc -O2 blosc2_chunk.c -I<prefix>/include -L<prefix>/lib -lblosc2 -lm -lpthread
 */
#include <blosc2.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec + t.tv_nsec * 1e-9; }

int main(int argc, char** argv) {
  FILE* f = fopen(argv[1], "rb"); if (!f) return 2;
  fseek(f, 0, SEEK_END); long n = ftell(f); fseek(f, 0, SEEK_SET);
  unsigned char* src = malloc(n); if (fread(src, 1, n, f) != (size_t)n) return 2; fclose(f);
  blosc2_init();
  int32_t nbytes, cbytes, blocksize; size_t typesize;
  blosc2_cbuffer_sizes(src, &nbytes, &cbytes, &blocksize);
  typesize = src[3];
  int nblocks = (nbytes + blocksize - 1) / blocksize;
  printf("version=%d versionlz=%d flags=0x%02x typesize=%zu nbytes=%d blocksize=%d cbytes=%d (file %ld) nblocks=%d header+offsets=%d B\n",
         src[0], src[1], src[2], typesize, nbytes, blocksize, cbytes, n, nblocks, 16 + 4 * nblocks);
  unsigned char* full = malloc(nbytes);
  double t0 = now();
  int rc = blosc2_decompress(src, (int32_t)n, full, nbytes);
  double t_full = now() - t0;
  printf("blosc2_decompress rc=%d  %.3f ms\n", rc, t_full * 1e3);
  unsigned char* full1 = malloc(nbytes);
  rc = blosc1_decompress(src, full1, nbytes);
  printf("blosc1_decompress rc=%d identical=%d\n", rc, memcmp(full, full1, nbytes) == 0);
  int nitems_total = nbytes / typesize;
  int starts[] = {0, nitems_total / 2, nitems_total - 3};
  int counts[] = {1, 5, 3};
  for (int i = 0; i < 3; i++) {
    unsigned char* part = malloc(counts[i] * typesize);
    t0 = now();
    int r1 = blosc1_getitem(src, starts[i], counts[i], part);
    double t1 = now() - t0;
    int ok1 = r1 == (int)(counts[i] * typesize) && memcmp(part, full + (size_t)starts[i] * typesize, r1) == 0;
    memset(part, 0, counts[i] * typesize);
    int r2 = blosc2_getitem(src, (int32_t)n, starts[i], counts[i], part, counts[i] * typesize);
    int ok2 = r2 == (int)(counts[i] * typesize) && memcmp(part, full + (size_t)starts[i] * typesize, r2) == 0;
    printf("getitem start=%d n=%d: blosc1_getitem rc=%d ok=%d (%.3f ms)  blosc2_getitem rc=%d ok=%d\n",
           starts[i], counts[i], r1, ok1, t1 * 1e3, r2, ok2);
    free(part);
  }
  /* sparse-buffer test: only header+offset table and ONE block are populated (what a range-fetch gives us) */
  {
    int32_t* bstarts = (int32_t*)(src + 16);
    int ok_all = 1; size_t fetched_max = 0;
    for (int k = 0; k < nblocks; k++) {
      int32_t s = bstarts[k], e = (k + 1 < nblocks) ? bstarts[k + 1] : cbytes;
      unsigned char* sp = calloc(cbytes, 1);
      memcpy(sp, src, 16 + 4 * nblocks);
      memcpy(sp + s, src + s, e - s);
      int first = (int)((int64_t)k * blocksize / typesize);
      int cnt = 2; unsigned char two[8];
      int r = blosc2_getitem(sp, cbytes, first + 1, cnt, two, sizeof two);
      if (r != (int)(cnt * typesize) || memcmp(two, full + (size_t)(first + 1) * typesize, r) != 0) ok_all = 0;
      if ((size_t)(e - s) > fetched_max) fetched_max = e - s;
      free(sp);
    }
    printf("sparse-buffer getitem (header+offsets+1 block only) over all %d blocks: ok=%d (largest block %zu B of %d)\n", nblocks, ok_all, fetched_max, cbytes);
  }
  /* timing: 1 item through getitem vs full decode, 200 reps */
  unsigned char one[16]; t0 = now();
  for (int i = 0; i < 200; i++) blosc2_getitem(src, (int32_t)n, (i * 7919) % nitems_total, 1, one, 16);
  printf("200x single-item blosc2_getitem: %.3f ms each (full decode %.3f ms)\n", (now() - t0) / 200 * 1e3, t_full * 1e3);
  blosc2_destroy();
  return 0;
}
