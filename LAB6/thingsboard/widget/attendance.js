/*
 * LAB 6 - WIDGET "Lab6 - Bảng điểm danh" (NT532.R12 - Nhóm 10)
 *
 * Nguồn dữ liệu: các device phòng (profile Attendance-Room). Mỗi lần điểm danh, server gửi các key
 * timestamp, room_id, student_name, student_id, confidence với cùng một ts -> widget ghép lại thành
 * một dòng. Key client_id gửi định kỳ khi phòng có Pi đang gửi ảnh, dùng để hiện trạng thái phòng.
 * Khoảng thời gian lấy theo bộ chọn thời gian của dashboard.
 */
var COLUMNS = ['Timestamp', 'Room ID', 'Student Name', 'MSSV', 'Độ tin cậy'];
var ONLINE_MS = 35000;
var XML_HEAD = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n';
var NS_MAIN = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main';
var NS_REL = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships';
var CRC_TABLE = null;

self.onInit = function () {
    self.rows = [];
    self.filtered = [];
    self.rooms = {};
    self.filter = { room: 'all', student: 'all', text: '' };
    var root = self.ctx.$container[0];
    root.innerHTML =
        '<div class="l6">' +
        '  <div class="l6-head"><div><h1>Điểm danh bằng khuôn mặt</h1>' +
        '    <p>NT532.R12 - Nhóm 10 · Lab 6</p></div>' +
        '    <div class="l6-actions"><button type="button" data-act="csv">Tải CSV</button>' +
        '    <button type="button" data-act="xlsx">Tải Excel</button></div></div>' +
        '  <div class="l6-rooms"></div>' +
        '  <div class="l6-filters">' +
        '    <label>Phòng<select data-f="room"></select></label>' +
        '    <label>Sinh viên<select data-f="student"></select></label>' +
        '    <label class="l6-grow">Tìm kiếm<input type="search" data-f="text" placeholder="Tên, MSSV, phòng, giờ..."></label>' +
        '    <span class="l6-count"></span></div>' +
        '  <div class="l6-wrap"><table><thead><tr>' +
        COLUMNS.map(function (c) { return '<th>' + c + '</th>'; }).join('') +
        '</tr></thead><tbody></tbody></table><div class="l6-empty"></div></div>' +
        '</div>';
    self.root = root;
    self.onChange = function (event) {
        var f = event.target.getAttribute('data-f');
        if (f) {
            self.filter[f] = event.target.value;
            render();
        }
    };
    self.onClick = function (event) {
        var target = event.target.closest('[data-act]');
        if (target) {
            (target.getAttribute('data-act') === 'csv' ? downloadCsv : downloadXlsx)();
        }
    };
    root.addEventListener('input', self.onChange);
    root.addEventListener('click', self.onClick);
    self.timer = setInterval(renderRooms, 5000);   // trạng thái phòng đổi theo thời gian dù không có dữ liệu mới
    self.loadTimer = setTimeout(function () {      // khoảng thời gian trống thì không có lần cập nhật nào
        self.loaded = true;
        render();
    }, 5000);
    collect();
};

self.onDataUpdated = function () {
    self.loaded = true;
    collect();
};

self.onDestroy = function () {
    clearInterval(self.timer);
    clearTimeout(self.loadTimer);
    self.root.removeEventListener('input', self.onChange);
    self.root.removeEventListener('click', self.onClick);
};

function collect() {
    var byPoint = {};
    var rooms = {};
    (self.ctx.data || []).forEach(function (item) {
        var ds = item.datasource || {};
        var key = item.dataKey && item.dataKey.name;
        var id = ds.entityId || '';
        if (!id) {
            return;
        }
        var room = rooms[id] = rooms[id] || { name: ds.entityName || id, seen: 0, client: '', count: 0 };
        (item.data || []).forEach(function (p) {
            if (p[1] === null || p[1] === undefined || p[1] === '') {
                return;
            }
            if (key === 'client_id') {
                if (p[0] > room.seen) {
                    room.seen = p[0];
                    room.client = String(p[1]);
                }
                return;
            }
            var k = id + '|' + p[0];
            byPoint[k] = byPoint[k] || { ts: Number(p[0]), roomKey: id };
            byPoint[k][key] = p[1];
        });
    });
    self.rows = Object.keys(byPoint).map(function (k) { return byPoint[k]; })
        .filter(function (r) { return r.student_name; })
        .sort(function (a, b) { return b.ts - a.ts; });
    self.rows.forEach(function (r) {
        r.confidence = Number(r.confidence);
        r.search = [r.timestamp, r.room_id, r.student_name, r.student_id].join(' ').toLowerCase();
        rooms[r.roomKey].count += 1;
    });
    self.rooms = rooms;
    setOptions('room', 'Tất cả phòng', unique('room_id'));
    setOptions('student', 'Tất cả sinh viên', unique('student_name'));
    renderRooms();
    render();
}

function unique(field) {
    var seen = {};
    self.rows.forEach(function (r) { seen[r[field]] = true; });
    return Object.keys(seen).sort(function (a, b) { return a.localeCompare(b, 'vi'); });
}

function setOptions(field, allText, values) {
    var select = self.root.querySelector('[data-f="' + field + '"]');
    if (values.indexOf(self.filter[field]) < 0) {
        self.filter[field] = 'all';
    }
    var html = '<option value="all">' + allText + '</option>' + values.map(function (v) {
        return '<option value="' + esc(v) + '">' + esc(v) + '</option>';
    }).join('');
    if (self['html_' + field] !== html) {
        select.innerHTML = html;
        self['html_' + field] = html;
    }
    select.value = self.filter[field];
}

function renderRooms() {
    var now = Date.now();
    self.root.querySelector('.l6-rooms').innerHTML = Object.keys(self.rooms).map(function (id) {
        return self.rooms[id];
    }).sort(function (a, b) { return a.name.localeCompare(b.name); }).map(function (room) {
        var online = now - room.seen < ONLINE_MS;
        var state = online ? room.client + ' đang gửi ảnh' : 'Không có Pi gửi ảnh';
        return '<div class="l6-room"><b>' + esc(room.name.replace(/^Room-/, 'Phòng ')) + '</b>' +
            '<span class="l6-state' + (online ? ' on' : '') + '">' + esc(state) + '</span>' +
            '<span class="l6-num">' + fmtInt(room.count) + ' lượt điểm danh</span></div>';
    }).join('');
}

function render() {
    var f = self.filter;
    var words = f.text.toLowerCase().split(/\s+/).filter(Boolean);
    self.filtered = self.rows.filter(function (r) {
        return (f.room === 'all' || r.room_id === f.room) &&
            (f.student === 'all' || r.student_name === f.student) &&
            words.every(function (w) { return r.search.indexOf(w) >= 0; });
    });
    self.root.querySelector('tbody').innerHTML = self.filtered.slice(0, 500).map(function (r) {
        return '<tr><td>' + esc(r.timestamp) + '</td><td>' + esc(r.room_id) + '</td><td class="l6-name">' +
            esc(r.student_name) + '</td><td>' + esc(r.student_id) + '</td><td>' +
            (r.confidence * 100).toFixed(1) + '%</td></tr>';
    }).join('');
    var empty = self.root.querySelector('.l6-empty');
    empty.style.display = self.filtered.length ? 'none' : 'block';
    empty.textContent = self.loaded ? 'Chưa có lần điểm danh nào khớp bộ lọc trong khoảng thời gian đã chọn.' : 'Đang tải dữ liệu...';
    self.root.querySelector('.l6-count').textContent = fmtInt(self.filtered.length) + ' / ' + fmtInt(self.rows.length) +
        ' lượt' + (self.filtered.length > 500 ? ' (hiện 500 lượt mới nhất, file tải về đủ)' : '');
}

function exportRows() {
    return self.filtered.map(function (r) {
        return [r.timestamp, r.room_id, r.student_name, String(r.student_id), r.confidence];
    });
}

function fileName(ext) {
    var d = new Date();
    return 'diem_danh_' + d.getFullYear() + p2(d.getMonth() + 1) + p2(d.getDate()) + '_' +
        p2(d.getHours()) + p2(d.getMinutes()) + p2(d.getSeconds()) + '.' + ext;
}

function downloadCsv() {
    var lines = [COLUMNS].concat(exportRows()).map(function (cols) { return cols.map(csvCell).join(','); });
    // BOM UTF-8 để Excel nhận đúng tiếng Việt
    saveBlob(new Blob(['\uFEFF' + lines.join('\r\n') + '\r\n'], { type: 'text/csv;charset=utf-8' }), fileName('csv'));
    toast('Đã tải ' + fmtInt(self.filtered.length) + ' dòng (CSV)');
}

// Tạo file .xlsx ngay trong trình duyệt (Office Open XML tối giản), không cần thư viện ngoài
function downloadXlsx() {
    var rows = exportRows();
    var sheet = XML_HEAD + '<worksheet xmlns="' + NS_MAIN + '">' +
        '<cols><col min="1" max="1" width="22" customWidth="1"/><col min="2" max="2" width="12" customWidth="1"/>' +
        '<col min="3" max="3" width="28" customWidth="1"/><col min="4" max="5" width="13" customWidth="1"/></cols><sheetData>' +
        '<row r="1">' + COLUMNS.map(function (c, i) { return strCell(cellRef(i, 1), c, 1); }).join('') + '</row>' +
        rows.map(function (cols, i) {
            var n = i + 2;
            return '<row r="' + n + '">' + cols.map(function (v, c) {
                return typeof v === 'number' ? '<c r="' + cellRef(c, n) + '"><v>' + v + '</v></c>' : strCell(cellRef(c, n), v, 0);
            }).join('') + '</row>';
        }).join('') + '</sheetData><autoFilter ref="A1:E' + (rows.length + 1) + '"/></worksheet>';
    var files = [
        ['[Content_Types].xml', XML_HEAD +
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">' +
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>' +
            '<Default Extension="xml" ContentType="application/xml"/>' +
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>' +
            '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>' +
            '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>' +
            '</Types>'],
        ['_rels/.rels', XML_HEAD +
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">' +
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>' +
            '</Relationships>'],
        ['xl/workbook.xml', XML_HEAD +
            '<workbook xmlns="' + NS_MAIN + '" xmlns:r="' + NS_REL + '">' +
            '<bookViews><workbookView activeTab="0"/></bookViews>' +
            '<sheets><sheet name="Diem danh" sheetId="1" r:id="rId1"/></sheets>' +
            '</workbook>'],
        ['xl/_rels/workbook.xml.rels', XML_HEAD +
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">' +
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>' +
            '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>' +
            '</Relationships>'],
        ['xl/styles.xml', XML_HEAD +
            '<styleSheet xmlns="' + NS_MAIN + '">' +
            '<numFmts count="1"><numFmt numFmtId="164" formatCode="dd/mm/yyyy hh:mm:ss"/></numFmts>' +
            '<fonts count="2"><font><sz val="11"/><name val="Calibri"/><family val="2"/></font>' +
            '<font><b/><sz val="11"/><color rgb="FFFFFFFF"/><name val="Calibri"/><family val="2"/></font></fonts>' +
            '<fills count="3"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>' +
            '<fill><patternFill patternType="solid"><fgColor rgb="FF1F5FAE"/><bgColor indexed="64"/></patternFill></fill></fills>' +
            '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>' +
            '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>' +
            '<cellXfs count="3"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>' +
            '<xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1"/>' +
            '<xf numFmtId="164" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/></cellXfs>' +
            '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>' +
            '</styleSheet>'],
        ['xl/worksheets/sheet1.xml', sheet]
    ];
    saveBlob(new Blob([zipStore(files)], {
        type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
    }), fileName('xlsx'));
    toast('Đã tải ' + fmtInt(rows.length) + ' dòng (Excel)');
}

function csvCell(value) {
    var s = String(value === null || value === undefined ? '' : value);
    // Chặn CSV injection khi mở bằng Excel (giá trị bắt đầu bằng = + - @ mà không phải số)
    if (/^[=+\-@]/.test(s) && !isFinite(Number(s))) {
        s = "'" + s;
    }
    if (/[",\r\n]/.test(s)) {
        s = '"' + s.replace(/"/g, '""') + '"';
    }
    return s;
}

function strCell(ref, text, style) {
    return '<c r="' + ref + '" t="inlineStr"' + (style ? ' s="' + style + '"' : '') + '><is><t xml:space="preserve">' +
        xmlEsc(text) + '</t></is></c>';
}

function cellRef(col, row) {
    return String.fromCharCode(65 + col) + row;
}

function xmlEsc(text) {
    return String(text === null || text === undefined ? '' : text)
        .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\uFFFE\uFFFF]/g, '')
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function zipStore(files) {
    var encoder = new TextEncoder();
    var chunks = [];
    var central = [];
    var offset = 0;
    var now = new Date();
    var dosTime = (now.getHours() << 11) | (now.getMinutes() << 5) | Math.floor(now.getSeconds() / 2);
    var dosDate = ((now.getFullYear() - 1980) << 9) | ((now.getMonth() + 1) << 5) | now.getDate();
    files.forEach(function (file) {
        var name = encoder.encode(file[0]);
        var data = encoder.encode(file[1]);
        var crc = crc32(data);
        var local = new DataView(new ArrayBuffer(30));
        local.setUint32(0, 0x04034b50, true);
        local.setUint16(4, 20, true);
        local.setUint16(6, 0x0800, true);     // tên file UTF-8
        local.setUint16(8, 0, true);          // store
        local.setUint16(10, dosTime, true);
        local.setUint16(12, dosDate, true);
        local.setUint32(14, crc, true);
        local.setUint32(18, data.length, true);
        local.setUint32(22, data.length, true);
        local.setUint16(26, name.length, true);
        local.setUint16(28, 0, true);
        chunks.push(new Uint8Array(local.buffer), name, data);

        var entry = new DataView(new ArrayBuffer(46));
        entry.setUint32(0, 0x02014b50, true);
        entry.setUint16(4, 20, true);
        entry.setUint16(6, 20, true);
        entry.setUint16(8, 0x0800, true);
        entry.setUint16(10, 0, true);
        entry.setUint16(12, dosTime, true);
        entry.setUint16(14, dosDate, true);
        entry.setUint32(16, crc, true);
        entry.setUint32(20, data.length, true);
        entry.setUint32(24, data.length, true);
        entry.setUint16(28, name.length, true);
        entry.setUint16(30, 0, true);
        entry.setUint16(32, 0, true);
        entry.setUint16(34, 0, true);
        entry.setUint16(36, 0, true);
        entry.setUint32(38, 0, true);
        entry.setUint32(42, offset, true);
        central.push(new Uint8Array(entry.buffer), name);
        offset += 30 + name.length + data.length;
    });
    var centralSize = central.reduce(function (sum, c) { return sum + c.length; }, 0);
    var end = new DataView(new ArrayBuffer(22));
    end.setUint32(0, 0x06054b50, true);
    end.setUint16(8, files.length, true);
    end.setUint16(10, files.length, true);
    end.setUint32(12, centralSize, true);
    end.setUint32(16, offset, true);
    return new Blob(chunks.concat(central, [new Uint8Array(end.buffer)]));
}

function crc32(bytes) {
    if (!CRC_TABLE) {
        CRC_TABLE = new Uint32Array(256);
        for (var n = 0; n < 256; n++) {
            var c = n;
            for (var k = 0; k < 8; k++) {
                c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
            }
            CRC_TABLE[n] = c >>> 0;
        }
    }
    var crc = 0xFFFFFFFF;
    for (var i = 0; i < bytes.length; i++) {
        crc = CRC_TABLE[(crc ^ bytes[i]) & 0xFF] ^ (crc >>> 8);
    }
    return (crc ^ 0xFFFFFFFF) >>> 0;
}

function saveBlob(blob, name) {
    var url = URL.createObjectURL(blob);
    var a = document.createElement('a');
    a.href = url;
    a.download = name;
    a.style.display = 'none';
    document.body.appendChild(a);
    a.click();
    setTimeout(function () {
        URL.revokeObjectURL(url);
        a.remove();
    }, 2000);
}

function toast(message) {
    try {
        self.ctx.showSuccessToast(message, 2500, 'bottom', 'right');
    } catch (e) {
        // không có toast cũng không sao
    }
}

function p2(n) {
    return (n < 10 ? '0' : '') + n;
}

function fmtInt(n) {
    return String(n).replace(/\B(?=(\d{3})+(?!\d))/g, '.');
}

function esc(text) {
    return String(text === undefined || text === null ? '' : text)
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

self.typeParameters = function () {
    return { dataKeysOptional: false, ignoreDataUpdateOnIntervalTick: true, embedTitlePanel: false, previewWidth: '100%', previewHeight: '500px' };
};
