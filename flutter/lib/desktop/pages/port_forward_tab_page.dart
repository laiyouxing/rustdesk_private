import 'dart:convert';

import 'package:desktop_multi_window/desktop_multi_window.dart';
import 'package:flutter/material.dart';
import 'package:flutter_hbb/common.dart';
import 'package:flutter_hbb/consts.dart';
import 'package:flutter_hbb/models/state_model.dart';
import 'package:flutter_hbb/desktop/pages/port_forward_page.dart';
import 'package:flutter_hbb/desktop/widgets/tabbar_widget.dart';
import 'package:flutter_hbb/utils/multi_window_manager.dart';
import 'package:get/get.dart';

class PortForwardTabPage extends StatefulWidget {
  final Map<String, dynamic> params;

  const PortForwardTabPage({Key? key, required this.params}) : super(key: key);

  @override
  State<PortForwardTabPage> createState() => _PortForwardTabPageState(params);
}

class _PortForwardTabPageState extends State<PortForwardTabPage> {
  late final DesktopTabController tabController;

  static const IconData selectedIcon = Icons.forward_sharp;
  static const IconData unselectedIcon = Icons.forward_outlined;

  _PortForwardTabPageState(Map<String, dynamic> params) {
    tabController =
        Get.put(DesktopTabController(tabType: DesktopTabType.portForward));
    tabController.onSelected = (id) {
      WindowController.fromWindowId(windowId())
          .setTitle(getWindowNameWithId(id));
    };
    tabController.onRemoved = (_, id) => onRemoveId(id);
    final peers = params['peers'];
    if (peers is List && peers.isNotEmpty) {
      for (final peer in peers) {
        if (peer is Map) {
          _addPortForwardTab(Map<String, dynamic>.from(peer));
        }
      }
    } else {
      _addPortForwardTab(params);
    }
  }

  void _addPortForwardTab(Map<String, dynamic> args) {
    final id = args['id'];
    final initialPortForwards = _parseInitialPortForwards(args);
    final tabs = tabController.state.value.tabs;
    final index = tabs.indexWhere((e) => e.key == id);
    if (index >= 0) {
      final page = tabs[index].page;
      if (initialPortForwards.isNotEmpty &&
          page is PortForwardPage &&
          !page.isRDP) {
        page.addInitialPortForwards(initialPortForwards);
      } else {
        debugPrint("port forward $id exists");
      }
      return;
    }
    tabController.add(TabInfo(
        key: id,
        label: id,
        selectedIcon: selectedIcon,
        unselectedIcon: unselectedIcon,
        page: PortForwardPage(
          key: ValueKey(id),
          id: id,
          password: args['password'],
          isSharedPassword: args['isSharedPassword'],
          tabController: tabController,
          isRDP: args['isRDP'] ?? false,
          forceRelay: args['forceRelay'],
          connToken: args['connToken'],
          initialPortForwards: initialPortForwards,
        )));
  }

  List<Map<String, dynamic>> _parseInitialPortForwards(
      Map<String, dynamic> args) {
    final raw = args['initialPortForwards'];
    if (raw is! List) return const [];
    final result = <Map<String, dynamic>>[];
    for (final item in raw) {
      if (item is Map) {
        result.add(Map<String, dynamic>.from(item));
      }
    }
    return result;
  }

  @override
  void initState() {
    super.initState();

    rustDeskWinManager.setMethodHandler((call, fromWindowId) async {
      debugPrint(
          "[Port Forward] call ${call.method} with args ${call.arguments} from window $fromWindowId");
      // for simplify, just replace connectionId
      if (call.method == kWindowEventNewPortForward) {
        final args = Map<String, dynamic>.from(jsonDecode(call.arguments));
        windowOnTop(windowId());
        final peers = args['peers'];
        if (peers is List && peers.isNotEmpty) {
          for (final peer in peers) {
            if (peer is Map) {
              _addPortForwardTab(Map<String, dynamic>.from(peer));
            }
          }
        } else {
          _addPortForwardTab(args);
        }
      } else if (call.method == "onDestroy") {
        tabController.clear();
      } else if (call.method == kWindowActionRebuild) {
        reloadCurrentWindow();
      }
    });
    Future.delayed(Duration.zero, () {
      restoreWindowPosition(WindowType.PortForward, windowId: windowId());
    });
  }

  @override
  Widget build(BuildContext context) {
    final child = Scaffold(
      backgroundColor: Theme.of(context).colorScheme.background,
      body: DesktopTab(
        controller: tabController,
        buildAllPages: true,
        onWindowCloseButton: () async {
          tabController.clear();
          return true;
        },
        tail: AddButton(),
        selectedBorderColor: MyTheme.accent,
        labelGetter: DesktopTab.tablabelGetter,
      ),
    );
    final tabWidget = isLinux
        ? buildVirtualWindowFrame(
            context,
            Scaffold(
                backgroundColor: Theme.of(context).colorScheme.background,
                body: child),
          )
        : workaroundWindowBorder(
            context,
            Container(
              decoration: BoxDecoration(
                  border: Border.all(color: MyTheme.color(context).border!)),
              child: child,
            ));
    return isMacOS || kUseCompatibleUiMode
        ? tabWidget
        : Obx(
            () => SubWindowDragToResizeArea(
              child: tabWidget,
              resizeEdgeSize: stateGlobal.resizeEdgeSize.value,
              enableResizeEdges: subWindowManagerEnableResizeEdges,
              windowId: stateGlobal.windowId,
            ),
          );
  }

  void onRemoveId(String id) {
    if (tabController.state.value.tabs.isEmpty) {
      WindowController.fromWindowId(windowId()).close();
    }
  }

  int windowId() {
    return widget.params["windowId"];
  }
}
