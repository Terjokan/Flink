// Compiles the shaders of gpui for Windows with Microsoft's d3dcompiler_47.dll, as fxc.exe
// would (/O3). scripts/build_portable.sh runs it under Wine: shaders.exe shaders.hlsl
#define COBJMACROS
#include <d3dcompiler.h>
#include <stdio.h>
#include <windows.h>

typedef HRESULT(WINAPI *Compile)(LPCWSTR, const D3D_SHADER_MACRO *, ID3DInclude *, LPCSTR, LPCSTR,
                                 UINT, UINT, ID3DBlob **, ID3DBlob **);

int wmain(int argc, wchar_t **argv) {
    static const char *modules[] = {"quad", "opaque_quad", "shadow", "path_tile", "underline",
                                    "monochrome_sprite", "subpixel_sprite", "polychrome_sprite"};
    static const char *stages[2][2] = {{"vertex", "vs"}, {"fragment", "ps"}};
    HMODULE dll = LoadLibraryW(L"d3dcompiler_47.dll");
    Compile compile = dll ? (Compile)GetProcAddress(dll, "D3DCompileFromFile") : NULL;
    if (argc != 2 || !compile) return 2;
    for (int m = 0; m < 8; m++) {
        for (int s = 0; s < 2; s++) {
            char entry[64], profile[16], name[64];
            ID3DBlob *code = NULL, *errors = NULL;
            FILE *out;
            sprintf_s(entry, sizeof entry, "%s_%s", modules[m], stages[s][0]);
            sprintf_s(profile, sizeof profile, "%s_4_1", stages[s][1]);
            sprintf_s(name, sizeof name, "%s_%s.cso", modules[m], stages[s][1]);
            if (FAILED(compile(argv[1], NULL, D3D_COMPILE_STANDARD_FILE_INCLUDE, entry, profile,
                               D3DCOMPILE_OPTIMIZATION_LEVEL3, 0, &code, &errors))) {
                printf("%s: %s\n", entry, errors ? (char *)ID3D10Blob_GetBufferPointer(errors) : "failed");
                return 1;
            }
            if (fopen_s(&out, name, "wb")) return 1;
            fwrite(ID3D10Blob_GetBufferPointer(code), 1, ID3D10Blob_GetBufferSize(code), out);
            fclose(out);
        }
    }
    return 0;
}
