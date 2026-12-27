import 'dart:async';
import 'dart:convert';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:flutter_hbb/common.dart';
import 'package:flutter_hbb/generated_bridge.dart'
    if (dart.library.html) 'package:flutter_hbb/web/bridge.dart';
import 'package:flutter_hbb/models/platform_model.dart';
import 'package:get/get.dart';
import 'package:uuid/uuid.dart';

enum RemotePowerAction { restart, shutdown }

String _titleKey(RemotePowerAction action) => action == RemotePowerAction.restart
    ? 'Restart remote device'
    : 'Shutdown remote device';

String _confirmKey(RemotePowerAction action) =>
    action == RemotePowerAction.restart
        ? 'Are you sure you want to restart'
        : 'Are you sure you want to shut down';

String _successKey(RemotePowerAction action) =>
    action == RemotePowerAction.restart
        ? 'Restarting remote device'
        : 'Shutting down remote device';

String _disabledTipKey(RemotePowerAction action) =>
    action == RemotePowerAction.restart
        ? 'remote_restart_disabled_tip'
        : 'remote_shutdown_disabled_tip';

/// Confirm and execute a remote restart/shutdown using a short-lived background
/// session. This is used from the address book, where no remote desktop session
/// (and therefore no [PeerInfo]) is available.
Future<void> showRemotePowerActionDialog({
  required String id,
  required String displayName,
  required RemotePowerAction action,
  required String password,
  required bool isSharedPassword,
  required bool forceRelay,
}) async {
  final confirmed = await gFFI.dialogManager.show<bool>((setState, close, context) {
    return CustomAlertDialog(
      title: Row(children: [
        const Icon(Icons.warning_rounded, color: Colors.redAccent, size: 28),
        Flexible(
          child: Text(translate(_titleKey(action))).paddingOnly(left: 10),
        ),
      ]),
      content: Text("${translate(_confirmKey(action))} \n$displayName ?"),
      actions: [
        dialogButton(
          'Cancel',
          icon: const Icon(Icons.close_rounded),
          onPressed: close,
          isOutline: true,
        ),
        dialogButton(
          'OK',
          icon: const Icon(Icons.done_rounded),
          onPressed: () => close(true),
        ),
      ],
      onCancel: close,
      onSubmit: () => close(true),
    );
  });
  if (confirmed != true) {
    return;
  }
  final flow = _RemotePowerFlow(
    id: id,
    action: action,
    password: password,
    isSharedPassword: isSharedPassword,
    forceRelay: forceRelay,
  );
  await flow.start();
}

class _RemotePowerFlow {
  _RemotePowerFlow({
    required this.id,
    required this.action,
    required this.password,
    required this.isSharedPassword,
    required this.forceRelay,
  });

  final String id;
  final RemotePowerAction action;
  final String password;
  final bool isSharedPassword;
  final bool forceRelay;

  final UuidValue sessionId = Uuid().v4obj();
  final Map<String, bool> _permissions = {};
  StreamSubscription<EventToUI>? _subscription;
  Timer? _deadline;
  Timer? _permissionTimer;
  Timer? _relayRetryTimer;
  bool _sessionAdded = false;
  bool _terminated = false;
  bool _uiClosed = false;
  bool _peerInfoSeen = false;
  bool _powerSent = false;
  bool _relayRetried = false;
  bool _passwordDialogOpen = false;
  bool _twoFaDialogOpen = false;

  String get _tagPrefix => 'remote-power-$sessionId';
  String get _loadingTag => '$_tagPrefix-loading';
  String get _passwordTag => '$_tagPrefix-password';
  String get _twoFaTag => '$_tagPrefix-2fa';

  Future<void> start() async {
    _showLoading();
    try {
      final addRes = bind.sessionAddSync(
        sessionId: sessionId,
        id: id,
        isFileTransfer: false,
        isViewCamera: false,
        isPortForward: false,
        isRdp: false,
        isTerminal: false,
        switchUuid: '',
        forceRelay: forceRelay,
        password: password,
        isSharedPassword: isSharedPassword,
        connToken: null,
      );
      if (addRes.isNotEmpty) {
        _finishWithError('Connection Error', addRes);
        return;
      }
      _sessionAdded = true;
      final stream = bind.sessionStart(sessionId: sessionId, id: id);
      _subscription = stream.listen(
        _onEvent,
        onError: (Object error) {
          if (_terminated) return;
          debugPrint('remote power stream error: $error');
          _finishWithError('Connection Error', error.toString());
        },
        onDone: _onSessionDone,
        cancelOnError: false,
      );
    } catch (e) {
      _finishWithError('Connection Error', e.toString());
      return;
    }
    _armDeadline(const Duration(seconds: 120));
  }

  void _showLoading() {
    gFFI.dialogManager.show((setState, close, context) {
      void cancel() {
        close();
        _cancel();
      }

      return CustomAlertDialog(
        content: Container(
          constraints: const BoxConstraints(maxWidth: 260),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              const SizedBox(height: 20),
              const Center(child: CircularProgressIndicator()),
              const SizedBox(height: 20),
              Center(
                child: Text(
                  translate('Connecting...'),
                  style: const TextStyle(fontSize: 15),
                ),
              ),
              const SizedBox(height: 20),
            ],
          ),
        ),
        actions: [
          dialogButton('Cancel', onPressed: cancel, isOutline: true),
        ],
        onCancel: cancel,
      );
    }, tag: _loadingTag);
  }

  void _showPasswordDialog(String title, String text) {
    if (_passwordDialogOpen) return;
    _passwordDialogOpen = true;
    _deadline?.cancel();
    _deadline = null;
    final controller = TextEditingController();
    gFFI.dialogManager.show((setState, close, context) {
      var submitted = false;

      void cancel() {
        close();
        _passwordDialogOpen = false;
        _cancel();
      }

      void submit() {
        if (submitted || _terminated) return;
        submitted = true;
        final pwd = controller.text;
        close();
        _passwordDialogOpen = false;
        if (_terminated) return;
        _armDeadline(const Duration(seconds: 120));
        _submitLogin(pwd);
      }

      return CustomAlertDialog(
        title: Text(translate(title)),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            if (text.isNotEmpty)
              Text(translate(text)).paddingOnly(bottom: 12),
            TextField(
              controller: controller,
              obscureText: true,
              autofocus: true,
              onSubmitted: (_) => submit(),
              decoration: InputDecoration(
                labelText: translate('Password'),
                border: const OutlineInputBorder(),
              ),
            ),
          ],
        ),
        actions: [
          dialogButton('Cancel', onPressed: cancel, isOutline: true),
          dialogButton('OK', onPressed: submit),
        ],
        onSubmit: submit,
        onCancel: cancel,
      );
    }, tag: _passwordTag);
  }

  void _show2FaDialog() {
    if (_twoFaDialogOpen) return;
    _twoFaDialogOpen = true;
    _deadline?.cancel();
    _deadline = null;
    final controller = TextEditingController();
    gFFI.dialogManager.show((setState, close, context) {
      var submitted = false;

      void cancel() {
        close();
        _twoFaDialogOpen = false;
        _cancel();
      }

      void submit() {
        if (submitted || _terminated) return;
        final code = controller.text.trim();
        if (!RegExp(r'^\d{6}$').hasMatch(code)) {
          showToast(translate('2FA code must be 6 digits.'));
          return;
        }
        submitted = true;
        close();
        _twoFaDialogOpen = false;
        if (_terminated) return;
        _armDeadline(const Duration(seconds: 120));
        _submit2Fa(code);
      }

      return CustomAlertDialog(
        title: Text(translate('enter-2fa-title')),
        content: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            TextField(
              controller: controller,
              autofocus: true,
              keyboardType: TextInputType.number,
              inputFormatters: [
                FilteringTextInputFormatter.digitsOnly,
                LengthLimitingTextInputFormatter(6),
              ],
              onSubmitted: (_) => submit(),
              decoration: InputDecoration(
                labelText: translate('2FA code'),
                border: const OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 8),
            Text(
              translate('2FA code must be 6 digits.'),
              style: const TextStyle(fontSize: 12),
            ),
          ],
        ),
        actions: [
          dialogButton('Cancel', onPressed: cancel, isOutline: true),
          dialogButton('OK', onPressed: submit),
        ],
        onSubmit: submit,
        onCancel: cancel,
      );
    }, tag: _twoFaTag);
  }

  void _showError(String title, String text) {
    gFFI.dialogManager.show((setState, close, context) {
      return CustomAlertDialog(
        title: null,
        content: msgboxContent('error', title, text),
        actions: [dialogButton('OK', onPressed: close)],
        onCancel: close,
      );
    });
  }

  void _onEvent(EventToUI event) {
    if (_terminated) return;
    if (event is! EventToUI_Event) return;
    final raw = event.field0;
    if (raw == 'close') {
      _onSessionDone();
      return;
    }
    if (raw.isEmpty) return;
    try {
      final decoded = json.decode(raw);
      if (decoded is! Map) return;
      final evt = Map<String, dynamic>.from(decoded);
      final name = evt['name']?.toString() ?? '';
      switch (name) {
        case 'permission':
          _onPermission(evt);
          break;
        case 'peer_info':
          _onPeerInfo();
          break;
        case 'msgbox':
          _onMsgBox(evt);
          break;
      }
    } catch (e) {
      debugPrint('remote power event parse failed: $e');
    }
  }

  void _onPermission(Map<String, dynamic> evt) {
    evt.forEach((key, value) {
      if (key == 'name' || key.isEmpty) return;
      _permissions[key] = value == true || value == 'true';
    });
    _schedulePowerCheck();
  }

  void _onPeerInfo() {
    _peerInfoSeen = true;
    _schedulePowerCheck();
  }

  void _schedulePowerCheck() {
    if (_terminated || _powerSent || !_peerInfoSeen) return;
    _permissionTimer?.cancel();
    _permissionTimer = Timer(const Duration(milliseconds: 300), () {
      if (_terminated || _powerSent) return;
      if (action == RemotePowerAction.shutdown) {
        if (_permissions['shutdown'] != true) {
          _finishWithError(_titleKey(action), _disabledTipKey(action));
          return;
        }
      } else if (_permissions['restart'] == false) {
        _finishWithError(_titleKey(action), _disabledTipKey(action));
        return;
      }
      _sendPower();
    });
  }

  Future<void> _sendPower() async {
    if (_terminated || _powerSent) return;
    _powerSent = true;
    _armDeadline(const Duration(seconds: 20));
    try {
      if (action == RemotePowerAction.restart) {
        await bind.sessionRestartRemoteDevice(sessionId: sessionId);
      } else {
        await bind.sessionShutdownRemoteDevice(sessionId: sessionId);
      }
    } catch (e) {
      if (!_terminated) {
        _finishWithError('Connection Error', e.toString());
      }
    }
  }

  void _onMsgBox(Map<String, dynamic> evt) {
    final type = evt['type']?.toString() ?? '';
    final title = evt['title']?.toString() ?? '';
    final text = evt['text']?.toString() ?? '';
    switch (type) {
      case 'input-password':
      case 're-input-password':
        _showPasswordDialog(title, text);
        break;
      case 'input-2fa':
        _show2FaDialog();
        break;
      case 'restarting':
        if (_powerSent && action == RemotePowerAction.restart) {
          _finishSuccess();
        } else {
          _finishWithError(title.isEmpty ? 'Connection Error' : title, text);
        }
        break;
      case 'shutting_down':
        if (_powerSent && action == RemotePowerAction.shutdown) {
          _finishSuccess();
        } else {
          _finishWithError(title.isEmpty ? 'Connection Error' : title, text);
        }
        break;
      case 'wait-remote-accept-nook':
      case 'wait-uac':
      case 'on-uac':
      case 'on-foreground-elevated':
        break;
      case 'relay-hint':
      case 'relay-hint2':
        _onRelayHint(title, text);
        break;
      case 'session-login':
      case 'session-re-login':
      case 'session-login-password':
      case 'session-login-re-password':
        _finishWithError(
          title.isEmpty ? 'Connection Error' : title,
          'login_linux_tip',
        );
        break;
      default:
        _finishWithError(title.isEmpty ? 'Connection Error' : title, text);
        break;
    }
  }

  void _onRelayHint(String title, String text) {
    if (_terminated || _powerSent) return;
    if (_relayRetryTimer != null) return;
    if (_relayRetried) {
      _finishWithError(title.isEmpty ? 'Connection Error' : title, text);
      return;
    }
    _relayRetried = true;
    _armDeadline(const Duration(seconds: 120));
    // The relay hint is emitted just before client io_loop calls
    // set_disconnected; reconnect immediately may be ignored while the
    // session is still in connecting state. Wait briefly before retrying.
    _relayRetryTimer = Timer(const Duration(milliseconds: 120), () {
      _relayRetryTimer = null;
      if (_terminated || _powerSent) return;
      bind.sessionReconnect(sessionId: sessionId, forceRelay: true)
          .catchError((e) {
        if (!_terminated) {
          _finishWithError('Connection Error', e.toString());
        }
      });
    });
  }

  Future<void> _submitLogin(String pwd) async {
    try {
      await bind.sessionLogin(
        sessionId: sessionId,
        osUsername: '',
        osPassword: '',
        password: pwd,
        remember: false,
      );
    } catch (e) {
      if (!_terminated) {
        _finishWithError('Connection Error', e.toString());
      }
    }
  }

  Future<void> _submit2Fa(String code) async {
    try {
      await bind.sessionSend2Fa(
        sessionId: sessionId,
        code: code,
        trustThisDevice: false,
      );
    } catch (e) {
      if (!_terminated) {
        _finishWithError('Connection Error', e.toString());
      }
    }
  }

  void _onSessionDone() {
    if (_terminated) return;
    if (_powerSent) {
      _finishSuccess();
    } else {
      _finishWithError('Connection Error', 'Connection lost');
    }
  }

  void _finishSuccess() {
    if (_terminated) return;
    _stopSession();
    _closeUi();
    showToast(translate(_successKey(action)));
  }

  void _finishWithError(String title, String text) {
    if (_terminated) return;
    _stopSession();
    _closeUi();
    _showError(title, text);
  }

  void _cancel() {
    if (_terminated) return;
    _stopSession();
    _closeUi();
  }

  void _armDeadline(Duration duration) {
    _deadline?.cancel();
    _deadline = Timer(duration, () {
      if (_terminated) return;
      _finishWithError('Connection Error', 'Timeout');
    });
  }

  void _stopSession() {
    if (_terminated) return;
    _terminated = true;
    _deadline?.cancel();
    _deadline = null;
    _permissionTimer?.cancel();
    _permissionTimer = null;
    _relayRetryTimer?.cancel();
    _relayRetryTimer = null;
    _subscription?.cancel();
    _subscription = null;
    if (_sessionAdded) {
      _sessionAdded = false;
      bind.sessionClose(sessionId: sessionId).catchError((e) {
        debugPrint('remote power session close failed: $e');
      });
    }
  }

  void _closeUi() {
    if (_uiClosed) return;
    _uiClosed = true;
    _passwordDialogOpen = false;
    _twoFaDialogOpen = false;
    gFFI.dialogManager.dismissByTag(_passwordTag);
    gFFI.dialogManager.dismissByTag(_twoFaTag);
    gFFI.dialogManager.dismissByTag(_loadingTag);
  }
}
