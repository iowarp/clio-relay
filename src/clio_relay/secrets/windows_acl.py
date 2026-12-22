"""Windows NTFS DACL tightening via pure ctypes (no-op on POSIX).

Python's ``os.chmod(..., 0o600)`` only toggles the DOS read-only bit on Windows and
leaves inherited ``Users`` / ``Authenticated Users`` read ACEs intact on non-profile
drives such as ``D:\\``. This helper applies a protected DACL granting full control
only to the current process user and ``NT AUTHORITY\\SYSTEM``.
"""

from __future__ import annotations

import ctypes
import sys
from pathlib import Path
from typing import Any, Final

_TOKEN_QUERY: Final[int] = 0x0008
_TOKEN_USER: Final[int] = 1
_WIN_LOCAL_SYSTEM_SID: Final[int] = 22
_SECURITY_MAX_SID_SIZE: Final[int] = 68

_SE_FILE_OBJECT: Final[int] = 1
_DACL_SECURITY_INFORMATION: Final[int] = 0x00000004
_PROTECTED_DACL_SECURITY_INFORMATION: Final[int] = 0x80000000

_FILE_ALL_ACCESS: Final[int] = 0x001F01FF
_SET_ACCESS: Final[int] = 2
_NO_INHERITANCE: Final[int] = 0x0
_SUB_CONTAINERS_AND_OBJECTS_INHERIT: Final[int] = 0x3

_NO_MULTIPLE_TRUSTEE: Final[int] = 0
_TRUSTEE_IS_SID: Final[int] = 0
_TRUSTEE_IS_USER: Final[int] = 1
_TRUSTEE_IS_WELL_KNOWN_GROUP: Final[int] = 5


class _SID_AND_ATTRIBUTES(ctypes.Structure):
    _fields_ = [
        ("Sid", ctypes.c_void_p),
        ("Attributes", ctypes.c_uint32),
    ]


class _TOKEN_USER_STRUCT(ctypes.Structure):
    _fields_ = [("User", _SID_AND_ATTRIBUTES)]


class _TRUSTEE_W(ctypes.Structure):
    _fields_ = [
        ("pMultipleTrustee", ctypes.c_void_p),
        ("MultipleTrusteeOperation", ctypes.c_uint32),
        ("TrusteeForm", ctypes.c_uint32),
        ("TrusteeType", ctypes.c_uint32),
        ("ptstrName", ctypes.c_void_p),
    ]


class _EXPLICIT_ACCESS_W(ctypes.Structure):
    _fields_ = [
        ("grfAccessPermissions", ctypes.c_uint32),
        ("grfAccessMode", ctypes.c_uint32),
        ("grfInheritance", ctypes.c_uint32),
        ("Trustee", _TRUSTEE_W),
    ]


def restrict_to_current_user(path: Path) -> None:
    """Restrict NTFS access on ``path`` to the current user and ``NT AUTHORITY\\SYSTEM``.

    No-op on non-Windows platforms. Raises ``OSError`` if Win32 ACL updates fail.
    """
    if sys.platform != "win32":
        return
    if not path.exists():
        return

    kernel32: Any = ctypes.WinDLL("kernel32", use_last_error=True)
    advapi32: Any = ctypes.WinDLL("advapi32", use_last_error=True)

    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = ctypes.c_int
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p

    advapi32.OpenProcessToken.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    advapi32.OpenProcessToken.restype = ctypes.c_int

    advapi32.GetTokenInformation.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_uint32),
    ]
    advapi32.GetTokenInformation.restype = ctypes.c_int

    advapi32.CreateWellKnownSid.argtypes = [
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_uint32),
    ]
    advapi32.CreateWellKnownSid.restype = ctypes.c_int

    advapi32.SetEntriesInAclW.argtypes = [
        ctypes.c_uint32,
        ctypes.POINTER(_EXPLICIT_ACCESS_W),
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    advapi32.SetEntriesInAclW.restype = ctypes.c_uint32

    advapi32.SetNamedSecurityInfoW.argtypes = [
        ctypes.c_wchar_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
    ]
    advapi32.SetNamedSecurityInfoW.restype = ctypes.c_uint32

    token = ctypes.c_void_p()
    if not advapi32.OpenProcessToken(
        kernel32.GetCurrentProcess(), _TOKEN_QUERY, ctypes.byref(token)
    ):
        raise ctypes.WinError(ctypes.get_last_error())

    new_dacl = ctypes.c_void_p()
    try:
        needed = ctypes.c_uint32(0)
        advapi32.GetTokenInformation(token, _TOKEN_USER, None, 0, ctypes.byref(needed))
        if needed.value == 0:
            raise ctypes.WinError(ctypes.get_last_error())
        user_buf = ctypes.create_string_buffer(needed.value)
        if not advapi32.GetTokenInformation(
            token, _TOKEN_USER, user_buf, needed.value, ctypes.byref(needed)
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        user_info = _TOKEN_USER_STRUCT.from_buffer(user_buf)
        user_sid = user_info.User.Sid

        sys_sid_buf = ctypes.create_string_buffer(_SECURITY_MAX_SID_SIZE)
        sys_sid_size = ctypes.c_uint32(_SECURITY_MAX_SID_SIZE)
        if not advapi32.CreateWellKnownSid(
            _WIN_LOCAL_SYSTEM_SID, None, sys_sid_buf, ctypes.byref(sys_sid_size)
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        sys_sid = ctypes.cast(sys_sid_buf, ctypes.c_void_p).value

        inheritance = _SUB_CONTAINERS_AND_OBJECTS_INHERIT if path.is_dir() else _NO_INHERITANCE
        entries = (_EXPLICIT_ACCESS_W * 2)()
        entries[0] = _EXPLICIT_ACCESS_W(
            grfAccessPermissions=_FILE_ALL_ACCESS,
            grfAccessMode=_SET_ACCESS,
            grfInheritance=inheritance,
            Trustee=_TRUSTEE_W(
                pMultipleTrustee=None,
                MultipleTrusteeOperation=_NO_MULTIPLE_TRUSTEE,
                TrusteeForm=_TRUSTEE_IS_SID,
                TrusteeType=_TRUSTEE_IS_USER,
                ptstrName=user_sid,
            ),
        )
        entries[1] = _EXPLICIT_ACCESS_W(
            grfAccessPermissions=_FILE_ALL_ACCESS,
            grfAccessMode=_SET_ACCESS,
            grfInheritance=inheritance,
            Trustee=_TRUSTEE_W(
                pMultipleTrustee=None,
                MultipleTrusteeOperation=_NO_MULTIPLE_TRUSTEE,
                TrusteeForm=_TRUSTEE_IS_SID,
                TrusteeType=_TRUSTEE_IS_WELL_KNOWN_GROUP,
                ptstrName=sys_sid,
            ),
        )

        acl_err = int(advapi32.SetEntriesInAclW(2, entries, None, ctypes.byref(new_dacl)))
        if acl_err != 0:
            raise ctypes.WinError(acl_err)

        sec_info = _DACL_SECURITY_INFORMATION | _PROTECTED_DACL_SECURITY_INFORMATION
        sec_err = int(
            advapi32.SetNamedSecurityInfoW(
                str(path), _SE_FILE_OBJECT, sec_info, None, None, new_dacl, None
            )
        )
        if sec_err != 0:
            raise ctypes.WinError(sec_err)
    finally:
        if new_dacl.value:
            kernel32.LocalFree(new_dacl)
        if token.value:
            kernel32.CloseHandle(token)
