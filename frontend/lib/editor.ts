import { create } from "zustand";
import type { Draft } from "./graph";

type Editor = {
  draft: Draft;
  past: Draft[];
  future: Draft[];
  reset: (draft: Draft) => void;
  change: (draft: Draft, checkpoint?: boolean) => void;
  checkpoint: () => void;
  undo: () => void;
  redo: () => void;
};

export const useEditor = create<Editor>((set, get) => ({
  draft: { name: "", shared: false, nodes: [], edges: [], options: {} },
  past: [],
  future: [],
  reset: (draft) => set({ draft, past: [], future: [] }),
  change: (draft, checkpoint = true) =>
    set((state) => ({
      draft,
      past: checkpoint ? [...state.past.slice(-39), state.draft] : state.past,
      future: checkpoint ? [] : state.future,
    })),
  checkpoint: () =>
    set((state) => ({
      past: [...state.past.slice(-39), state.draft],
      future: [],
    })),
  undo: () => {
    const { past, future, draft } = get();
    if (past.length)
      set({
        draft: past.at(-1),
        past: past.slice(0, -1),
        future: [draft, ...future],
      });
  },
  redo: () => {
    const { past, future, draft } = get();
    if (future.length)
      set({
        draft: future[0],
        past: [...past, draft],
        future: future.slice(1),
      });
  },
}));
