/**
 * The state shown at the top right of a workflow card.
 *
 * `loadedState` is the state of the dataset the workflow has loaded, or null
 * when it has none: a workflow that never loaded a dataset is empty, which is
 * an answer and not a wait.
 */
export function cardStateLabel(answered: boolean, loadedState: string | null): string {
  if (!answered) return "loading";
  return loadedState ?? "Empty";
}
