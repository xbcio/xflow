import * as React from "react";

/**
 * Asks the browser to confirm before the tab closes or reloads while `active`
 * is true. The listener exists only for that span and depends on the boolean
 * alone, so it is not re-registered as the user types.
 */
export function useLeaveGuard(active: boolean): void {
  React.useEffect(() => {
    if (!active) return undefined;
    const onBeforeUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      // Legacy assignment some browsers still require; the text itself is ignored.
      event.returnValue = "";
    };
    window.addEventListener("beforeunload", onBeforeUnload);
    return () => window.removeEventListener("beforeunload", onBeforeUnload);
  }, [active]);
}
