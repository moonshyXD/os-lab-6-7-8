#include "common.h"

void buildSP(const char *pattern, uint32_t m, uint32_t *sp) {
    uint32_t i = 1, j = 0;
    sp[0] = 0;

    while (i < m) {
        if (pattern[i] == pattern[j]) {
            sp[i++] = ++j;
        } else if (j != 0) {
            j = sp[j - 1];
        } else {
            sp[i++] = 0;
        }
    }
}

size_t kmp(const char *text, size_t n, const char *pattern, uint32_t m,
           const uint32_t *sp, uint32_t *matched, uint32_t offset,
           uint32_t *hits) {
    size_t i = 0, count = 0;
    uint32_t j = *matched;

    while (i < n) {
        if (text[i] == pattern[j]) {
            i++;
            j++;

            if (j == m) {
                hits[count++] = offset + i - m;
                j = sp[j - 1];
            }
        } else if (j != 0) {
            j = sp[j - 1];
        } else {
            i++;
        }
    }

    *matched = j;
    return count;
}
