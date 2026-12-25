import { useEffect, type ReactNode } from "react";
import { Menu, X } from "lucide-react";
import { colors } from "@/theme/colors";

const PANEL_SHADOW = "lg:shadow-[0px_3px_12px_rgba(0,0,0,0.09)]";

type Props = {
  sidebar: ReactNode;
  menuOpen: boolean;
  onMenuOpenChange: (open: boolean) => void;
  /** Right side of the mobile top bar. */
  headerAction?: ReactNode;
  contentShadow?: boolean;
  children: ReactNode;
};

/** Fixed sidebar from 1024px up; top bar + slide-in drawer below that. */
export function AppShell({
  sidebar,
  menuOpen,
  onMenuOpenChange,
  headerAction,
  contentShadow = false,
  children,
}: Props) {
  useEffect(() => {
    if (!menuOpen) {
      return;
    }
    const onKeyDown = (e: KeyboardEvent) => {
      // A dialog opened from the sidebar handles Escape itself.
      if (e.key === "Escape" && !document.querySelector('[role="dialog"]')) {
        onMenuOpenChange(false);
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [menuOpen, onMenuOpenChange]);

  return (
    <div
      className={`flex max-lg:flex-col h-full w-full ${colors.page.shellBg} lg:p-4 lg:gap-4 overflow-hidden font-sans`}
    >
      <header
        className={`lg:hidden shrink-0 flex items-center gap-2 px-2 pt-[env(safe-area-inset-top)] ${colors.basic.bgWhite} border-b ${colors.neutral.border200}`}
      >
        <button
          type="button"
          onClick={() => onMenuOpenChange(true)}
          aria-label="Mở menu"
          aria-expanded={menuOpen}
          className={`w-[44px] h-[52px] flex items-center justify-center cursor-pointer ${colors.neutral.text700}`}
        >
          <Menu className="w-[22px] h-[22px]" />
        </button>
        <span className={`flex-1 text-[17px] font-bold tracking-tight ${colors.neutral.text900}`}>JOB SEEKER</span>
        {headerAction}
      </header>

      {menuOpen && (
        <div
          className={`lg:hidden fixed inset-0 z-40 ${colors.basic.bgBlackOverlay}`}
          onClick={() => onMenuOpenChange(false)}
          aria-hidden
        />
      )}

      <div
        className={`w-[320px] shrink-0 ${colors.basic.bgWhite} rounded-[28px] border ${colors.neutral.border100} flex flex-col overflow-y-hidden overflow-x-visible ${PANEL_SHADOW} max-lg:fixed max-lg:inset-y-0 max-lg:left-0 max-lg:z-50 max-lg:w-[min(320px,85vw)] max-lg:rounded-none max-lg:pt-[env(safe-area-inset-top)] max-lg:pb-[env(safe-area-inset-bottom)] max-lg:transition-[translate,visibility] max-lg:duration-200 max-lg:[&>aside]:min-h-0 ${
          menuOpen ? "" : "max-lg:invisible max-lg:-translate-x-full"
        }`}
      >
        <button
          type="button"
          onClick={() => onMenuOpenChange(false)}
          aria-label="Đóng menu"
          className={`lg:hidden absolute right-2 top-[calc(env(safe-area-inset-top)+18px)] w-[44px] h-[44px] flex items-center justify-center cursor-pointer ${colors.neutral.text500}`}
        >
          <X className="w-[20px] h-[20px]" />
        </button>
        {sidebar}
      </div>

      <div
        className={`flex-1 min-h-0 ${colors.basic.bgWhite} rounded-[28px] max-lg:rounded-none flex flex-col overflow-hidden ${
          contentShadow ? PANEL_SHADOW : ""
        }`}
      >
        {children}
      </div>
    </div>
  );
}
