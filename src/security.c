#include <R.h>
#include <Rinternals.h>
#include <R_ext/Rdynload.h>
#include <sys/stat.h>
#include <sys/statvfs.h>

/* Fixed 32-byte digests: no early exit or value-dependent loop bounds. */
SEXP dshpc_constant_time_equal(SEXP left, SEXP right) {
    if (TYPEOF(left) != RAWSXP || TYPEOF(right) != RAWSXP ||
        XLENGTH(left) != 32 || XLENGTH(right) != 32)
        error("Expected two SHA-256 digests.");
    volatile unsigned int different = 0;
    for (int i = 0; i < 32; ++i) different |= RAW(left)[i] ^ RAW(right)[i];
    return ScalarLogical(different == 0);
}

SEXP dshpc_file_identity(SEXP path) {
    if (TYPEOF(path) != STRSXP || XLENGTH(path) != 1)
        error("Expected one file path.");
    struct stat value;
    if (lstat(CHAR(STRING_ELT(path, 0)), &value) != 0)
        error("Cannot inspect output file.");
    SEXP result = PROTECT(allocVector(VECSXP, 7));
    SEXP names = PROTECT(allocVector(STRSXP, 7));
    const char *labels[] = {"regular", "nlink", "size", "inode", "device", "mtime", "ctime"};
    SET_VECTOR_ELT(result, 0, ScalarLogical(S_ISREG(value.st_mode)));
    SET_VECTOR_ELT(result, 1, ScalarReal((double) value.st_nlink));
    SET_VECTOR_ELT(result, 2, ScalarReal((double) value.st_size));
    SET_VECTOR_ELT(result, 3, ScalarReal((double) value.st_ino));
    SET_VECTOR_ELT(result, 4, ScalarReal((double) value.st_dev));
    SET_VECTOR_ELT(result, 5, ScalarReal((double) value.st_mtime));
    SET_VECTOR_ELT(result, 6, ScalarReal((double) value.st_ctime));
    for (int i = 0; i < 7; ++i) SET_STRING_ELT(names, i, mkChar(labels[i]));
    setAttrib(result, R_NamesSymbol, names);
    UNPROTECT(2);
    return result;
}

SEXP dshpc_free_disk(SEXP path) {
    if (TYPEOF(path) != STRSXP || XLENGTH(path) != 1)
        error("Expected one storage path.");
    struct statvfs value;
    if (statvfs(CHAR(STRING_ELT(path, 0)), &value) != 0)
        error("Cannot inspect storage capacity.");
    return ScalarReal((double) value.f_bavail * (double) value.f_frsize);
}

static const R_CallMethodDef call_methods[] = {
    {"C_dshpc_constant_time_equal", (DL_FUNC) &dshpc_constant_time_equal, 2},
    {"C_dshpc_file_identity", (DL_FUNC) &dshpc_file_identity, 1},
    {"C_dshpc_free_disk", (DL_FUNC) &dshpc_free_disk, 1},
    {NULL, NULL, 0}
};

void R_init_dsHPC(DllInfo *dll) {
    R_registerRoutines(dll, NULL, call_methods, NULL, NULL);
    R_useDynamicSymbols(dll, FALSE);
    R_forceSymbols(dll, TRUE);
}
