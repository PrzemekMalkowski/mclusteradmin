// Copyright (C) 2026  Przemysław Malkowski
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// zstd compression of the data in HTML exports.

package main

import (
	"io"
	"net/http"
	"strconv"

	"github.com/klauspost/compress/zstd"
)

const maxExportBytes = 1 << 30

// handleExportCompress returns the request body compressed with zstd. The body
// is the export the browser put together; nothing is stored.
func handleExportCompress(w http.ResponseWriter, r *http.Request) {
	level, err := strconv.Atoi(r.URL.Query().Get("level"))
	if err != nil || level < 1 || level > 22 {
		jsonErr(w, "level must be between 1 and 22", 400)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxExportBytes))
	if err != nil {
		jsonErr(w, err.Error(), 400)
		return
	}
	packed, err := zstdCompress(data, level)
	if err != nil {
		jsonErr(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/zstd")
	_, _ = w.Write(packed)
}

// zstdCompress takes the usual levels, 1 to 22; the encoder has four speeds and
// picks one of them. 8 MB is the window every zstd decoder has to support.
func zstdCompress(data []byte, level int) ([]byte, error) {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)), zstd.WithWindowSize(8<<20))
	if err != nil {
		return nil, err
	}
	defer enc.Close()
	return enc.EncodeAll(data, nil), nil
}
