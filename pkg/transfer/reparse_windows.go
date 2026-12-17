// Copyright (C) 2026 The lapis-p2p Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package transfer

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// reparseTag returns the reparse tag of the entry name (one component) of p,
// 0 if it is not a reparse point. os.FileInfo does not carry the tag, so the
// entry itself is opened, relative to p's handle.
func reparseTag(p *os.Root, name string) (uint32, error) {
	d, err := p.Open(".")
	if err != nil {
		return 0, err
	}
	defer d.Close()
	object, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, err
	}
	attrs := &windows.OBJECT_ATTRIBUTES{
		RootDirectory: windows.Handle(d.Fd()),
		ObjectName:    object,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	attrs.Length = uint32(unsafe.Sizeof(*attrs))
	var h windows.Handle
	var status windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(&h, windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE, attrs, &status, nil, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_OPEN,
		windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if err != nil {
		var nt windows.NTStatus
		if errors.As(err, &nt) {
			err = nt.Errno() // so that a vanished entry is fs.ErrNotExist
		}
		return 0, &os.PathError{Op: "open", Path: name, Err: err}
	}
	defer windows.CloseHandle(h)
	var info struct{ Attributes, Tag uint32 }
	if err := windows.GetFileInformationByHandleEx(h, windows.FileAttributeTagInfo,
		(*byte)(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		return 0, &os.PathError{Op: "stat", Path: name, Err: err}
	}
	if info.Attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return 0, nil
	}
	return info.Tag, nil
}

// linkCount returns the number of names of the open file.
func linkCount(f *os.File) (uint64, error) {
	var d windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &d); err != nil {
		return 0, err
	}
	return uint64(d.NumberOfLinks), nil
}
