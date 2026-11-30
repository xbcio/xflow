import { Modal } from "antd";
import * as React from "react";
import { type ShortcutScope, editorShortcuts } from "../editorShortcuts";

/**
 * The panel's tab cycle ends on this sentinel. AntD 6's dialog trap
 * (`@rc-component/util`'s `useLockFocus`) only recovers on `focusin`, and a Tab
 * past the last stop of a dialog rendered at the end of the document moves
 * focus to the browser chrome, which fires none — `document.activeElement`
 * became `<body>`, where Delete reached the canvas behind the open panel. The
 * sentinel is focusable but invisible: reaching it wraps to the first stop.
 */
const SHORTCUTS_STOP_SELECTOR =
  'button:not([disabled]), a[href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

function wrapShortcutsFocus(event: React.FocusEvent<HTMLDivElement>): void {
  const dialog = event.currentTarget.closest<HTMLElement>(".xflow-editor-shortcuts-modal");
  const stops = dialog?.querySelectorAll<HTMLElement>(SHORTCUTS_STOP_SELECTOR);
  const first = stops
    ? [...stops].find((stop) => !stop.hasAttribute("data-xflow-shortcuts-sentinel"))
    : undefined;
  first?.focus({ preventScroll: true });
}

/**
 * Renders the same `editorShortcuts` list the window handler dispatches from,
 * so this reference cannot advertise a key the editor does not honor.
 */
export function ShortcutsHelp({ open, onClose }: { open: boolean; onClose: () => void }): React.ReactElement {
  const groups: { title: string; scope: ShortcutScope }[] = [
    { title: "画布", scope: "canvas" },
    { title: "全局", scope: "global" }
  ];

  return (
    <Modal
      className="xflow-editor-shortcuts-modal"
      classNames={{
        body: "xflow-editor-shortcuts",
        container: "xflow-editor-shortcuts__content",
        header: "xflow-editor-shortcuts__header"
      }}
      footer={null}
      getContainer={false}
      open={open}
      title="快捷键"
      onCancel={onClose}
      // The sentinel sits after the panel, so the browser's own Tab order ends
      // on it before it can leave the document; rc's focus ring needs it last.
      modalRender={(node) => (
        <>
          {node}
          <div
            className="xflow-editor-sr-only"
            data-xflow-shortcuts-sentinel=""
            tabIndex={0}
            onFocus={wrapShortcutsFocus}
          />
        </>
      )}
    >
      {groups.map((group) => (
        <section className="xflow-editor-shortcuts__group" key={group.scope} aria-label={group.title}>
          <h3 className="xflow-editor-shortcuts__group-title">{group.title}</h3>
          <dl className="xflow-editor-shortcuts__list">
            {editorShortcuts.filter((shortcut) => shortcut.scope === group.scope).map((shortcut) => (
              <div className="xflow-editor-shortcuts__row" key={shortcut.id}>
                <dt className="xflow-editor-shortcuts__label">{shortcut.label}</dt>
                <dd className="xflow-editor-shortcuts__keys"><kbd>{shortcut.keys}</kbd></dd>
              </div>
            ))}
          </dl>
        </section>
      ))}
      <p className="xflow-editor-shortcuts__note">
        删除与退格键删除当前选中项：选中连线时删除连线，否则删除选中节点。
      </p>
    </Modal>
  );
}
