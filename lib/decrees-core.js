// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
//
// SPDX-License-Identifier: AGPL-3.0-or-later

var Decrees = module.exports;
var Util = require("./common-util");
var Fs = require("fs");
var Path = require("path");
var readFileBin = require("./stream-file").readFileBin;
var Schedule = require("./schedule");
var Fse = require("fs-extra");
var nThen = require("nthen");


const Utils = Decrees.Utils = {};
var isString = (str) => {
    return typeof(str) === "string";
};
var isInteger = function (n) {
    return !(typeof(n) !== 'number' || isNaN(n) || (n % 1) !== 0);
};
Utils.args_isBoolean = function (args) {
    return !(!Array.isArray(args) || typeof(args[0]) !== 'boolean');
};
Utils.args_isString = function (args) {
    return !(!Array.isArray(args) || !isString(args[0]));
};
Utils.args_isInteger = function (args) {
    return !(!Array.isArray(args) || !isInteger(args[0]));
};
Utils.args_isPositiveInteger = function (args) {
    return Array.isArray(args) && isInteger(args[0]) && args[0] > 0;
};


Decrees.create = (name, commands) => {
    // [<command>, <args>, <author>, <time>]
    const handleCommand = function (Env, line) {
        var command = line[0];
        var args = line[1];

        if (typeof(commands[command]) !== 'function') {
            throw new Error("DECREE_UNSUPPORTED_COMMAND");
        }

        var outcome = commands[command](Env, args);
        if (outcome) {
            // trigger Env change event...
            Env.envUpdated.fire();
        }
        return outcome;
    };

    const createLineHandler = function (Env) {
        var Log = Env.Log;

        var index = -1;

        return function (err, line) {
            index++;
            if (err) {
                // Log the error and bail out
                return void Log.error("DECREE_LINE_ERR", {
                    error: err.message,
                    index: index,
                    line: line,
                });
            }

            if (Array.isArray(line)) {
                try {
                    return void handleCommand(Env, line);
                } catch (err2) {
                    return void Log.error("DECREE_COMMAND_ERR", {
                        error: err2.message,
                        index: index,
                        line: line,
                    });
                }
            }

            Log.error("DECREE_HANDLER_WEIRD_LINE", {
                line: line,
                index: index,
            });
        };
    };

    const load = function (Env, _cb) {
        Env.scheduleDecree = Env.scheduleDecree || Schedule();

        var cb = Util.once(Util.mkAsync(function (err) {
            if (err && err.code !== 'ENOENT') {
                return void _cb(err);
            }
            _cb();
        }));

        Env.scheduleDecree.blocking('', function (unblock) {
            var done = Util.once(Util.both(cb, unblock));
            nThen(function (w) {
                // ensure that the path to the decree log exists
                Fse.mkdirp(Env.paths.decree, w(function (err) {
                    if (!err) { return; }
                    w.abort();
                    done(err);
                }));
            }).nThen(function () {
                var decreeName = Path.join(Env.paths.decree, name);
                var stream = Fs.createReadStream(decreeName, {start: 0});
                var handler = createLineHandler(Env);
                readFileBin(stream, function (msgObj, next) {
                    var text = msgObj.buff.toString('utf8');
                    try {
                        handler(void 0, JSON.parse(text));
                    } catch (err) {
                        handler(err, text);
                    }
                    next();
                }, function (err) {
                    done(err);
                });
            });
        });
    };

    const write = function (Env, decree, _cb) {
        var path = Path.join(Env.paths.decree, name);
        Env.scheduleDecree.ordered('', function (next) {
            var cb = Util.both(Util.mkAsync(_cb), next);
            Fs.appendFile(path, JSON.stringify(decree) + '\n', cb);
        });
    };

    // Watch the decree file for appended lines and apply them live.
    //
    // The default flow is: changes to Env (custom limits, admin keys, ...)
    // happen via admin-rpc commands, which call handleCommand on the live
    // main-worker Env and then write the decree to disk. Operators or
    // plugins running in http-worker context cannot do that directly because
    // their Env is a serialised snapshot (see http-worker.js); their only
    // option is to append the decree to the file and wait for a restart.
    //
    // This watcher closes that gap. After load() has populated Env from the
    // existing file, watch() arms an Fs.watch and applies any further
    // appended lines via handleCommand on the live Env. The existing
    // throttledEnvChange in server.js then propagates the updated Env to
    // every http-worker over IPC within ~250 ms.
    //
    // Behaviour:
    //  - cursor: the byte offset up to which we have already consumed
    //  - debounce: Fs.watch fires multiple events per append on Linux; a
    //    short debounce coalesces them into a single read pass
    //  - pending buffer: if the watcher fires mid-append (no trailing
    //    newline yet) the partial last line is held until the next pass
    //  - truncation: if the file shrinks (operator manually edited it),
    //    reset the cursor instead of looping forever
    //  - per-line errors: malformed JSON or rejected commands are logged
    //    and skipped, never kill the watcher
    //
    // Returns a stop() function that closes the underlying Fs.watch handle
    // (mainly useful in tests; production code can ignore it).
    const watch = function (Env, opts) {
        opts = opts || {};
        var Log = Env.Log || { info: function () {}, warn: function () {}, error: function () {} };
        var path = Path.join(Env.paths.decree, name);

        var lastOffset;
        try {
            lastOffset = Fs.statSync(path).size;
        } catch (e) {
            if (e.code === 'ENOENT') {
                lastOffset = 0;
            } else {
                Log.error('DECREE_WATCH_STAT_INIT', { error: e.message });
                return function () {};
            }
        }
        var pendingBuffer = '';

        var applyNewLines = function () {
            var stat;
            try { stat = Fs.statSync(path); } catch (e) {
                if (e.code !== 'ENOENT') {
                    Log.error('DECREE_WATCH_STAT', { error: e.message });
                }
                return;
            }
            if (stat.size === lastOffset) { return; }
            if (stat.size < lastOffset) {
                Log.warn('DECREE_WATCH_TRUNCATED', {
                    oldOffset: lastOffset,
                    newSize: stat.size,
                });
                lastOffset = stat.size;
                pendingBuffer = '';
                return;
            }

            var bytesToRead = stat.size - lastOffset;
            var buf = Buffer.alloc(bytesToRead);
            var fd;
            try {
                fd = Fs.openSync(path, 'r');
                Fs.readSync(fd, buf, 0, bytesToRead, lastOffset);
            } catch (e) {
                Log.error('DECREE_WATCH_READ', { error: e.message });
                if (fd !== undefined) { try { Fs.closeSync(fd); } catch (_) { /* ignore */ } }
                return;
            }
            Fs.closeSync(fd);

            var text = pendingBuffer + buf.toString('utf8');
            var parts = text.split('\n');
            // The last element may be incomplete (no trailing newline yet);
            // hold it for the next pass.
            pendingBuffer = parts.pop() || '';

            var appliedCount = 0;
            for (var i = 0; i < parts.length; i++) {
                var line = parts[i].trim();
                if (!line) { continue; }
                var decree;
                try {
                    decree = JSON.parse(line);
                } catch (e) {
                    Log.error('DECREE_WATCH_PARSE', {
                        line: line.slice(0, 200),
                        error: e.message,
                    });
                    continue;
                }
                if (!Array.isArray(decree)) {
                    Log.error('DECREE_WATCH_NOT_ARRAY', { line: line.slice(0, 200) });
                    continue;
                }
                try {
                    handleCommand(Env, decree);
                    appliedCount++;
                } catch (e) {
                    Log.error('DECREE_WATCH_APPLY', {
                        decree: decree,
                        error: e.message,
                    });
                }
            }

            // Advance the cursor only past the lines we fully consumed.
            // The pending tail stays unread until next time.
            lastOffset = stat.size - Buffer.byteLength(pendingBuffer, 'utf8');

            if (appliedCount > 0) {
                Log.info('DECREE_WATCH_APPLIED', {
                    count: appliedCount,
                    newOffset: lastOffset,
                });
                if (typeof Env.flushCache === 'function') { Env.flushCache(); }
            }
        };

        var debounceMs = typeof opts.debounceMs === 'number' ? opts.debounceMs : 50;
        var debounceTimer = null;
        var onChange = function () {
            if (debounceTimer) { return; }
            debounceTimer = setTimeout(function () {
                debounceTimer = null;
                applyNewLines();
            }, debounceMs);
        };

        var watcher;
        try {
            watcher = Fs.watch(path, { persistent: false }, onChange);
        } catch (e) {
            Log.error('DECREE_WATCH_INIT', { error: e.message });
            return function () {};
        }
        Log.info('DECREE_WATCH_STARTED', {
            path: path,
            initialOffset: lastOffset,
            debounceMs: debounceMs,
        });

        return function stop() {
            if (debounceTimer) {
                clearTimeout(debounceTimer);
                debounceTimer = null;
            }
            try { watcher.close(); } catch (_) { /* ignore */ }
        };
    };

    return {
        handleCommand,
        load,
        write,
        watch
    };
};
