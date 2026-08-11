import { requiredElement } from "./dom-query";

export const savedTableViewElements = {
  tableViewButton: requiredElement("#table-view-button", HTMLButtonElement),
  savedTableViewDialog: requiredElement("#saved-table-view-dialog", HTMLDialogElement),
  savedTableViewForm: requiredElement("#saved-table-view-form", HTMLFormElement),
  savedTableViewSelect: requiredElement("#saved-table-view-select", HTMLSelectElement),
  savedTableViewName: requiredElement("#saved-table-view-name", HTMLInputElement),
  savedTableViewFilter: requiredElement("#saved-table-view-filter", HTMLInputElement),
  savedTableViewPageSize: requiredElement("#saved-table-view-page-size", HTMLSelectElement),
  savedTableViewSort: requiredElement("#saved-table-view-sort", HTMLInputElement),
  savedTableViewColumns: requiredElement("#saved-table-view-columns", HTMLElement),
  savedTableViewError: requiredElement("#saved-table-view-error", HTMLElement),
  savedTableViewDelete: requiredElement("#saved-table-view-delete", HTMLButtonElement),
  savedTableViewClose: requiredElement("#saved-table-view-close", HTMLButtonElement),
  savedTableViewApply: requiredElement("#saved-table-view-apply", HTMLButtonElement),
};
