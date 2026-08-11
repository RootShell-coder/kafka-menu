import { refreshAudit } from "./audit";
import { state } from "./state";
import { resetCurrentTablePage } from "./table-view";

export function showAuditFiltersDialog(): void {
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog";
  dialog.innerHTML = `<form method="dialog" class="editor-form">
    <header><div><p class="eyebrow">Audit history</p><h2>Filter audit events</h2></div><button type="button" class="icon-button close" aria-label="Close">×</button></header>
    <div class="form-grid">
      <label><span>Principal</span><input name="principal" autocomplete="off"></label>
      <label><span>Cluster</span><input name="cluster" autocomplete="off"></label>
      <label class="wide-field"><span>Operation</span><input name="operation" placeholder="topic.create" autocomplete="off"></label>
      <label><span>Result</span><select name="result"><option value="all">All results</option><option value="success">Success</option><option value="failure">Failure</option></select></label>
      <label><span>From</span><input name="from" type="datetime-local"></label>
      <label><span>To</span><input name="to" type="datetime-local"></label>
    </div>
    <footer class="dialog-actions"><button type="button" class="action-button clear">Clear</button><button type="button" class="action-button cancel">Cancel</button><button type="submit" class="action-button primary">Apply filters</button></footer>
  </form>`;
  document.body.append(dialog);
  const form = dialog.querySelector("form") as HTMLFormElement;
  setValue(form,"principal",state.auditFilters.principal); setValue(form,"cluster",state.auditFilters.cluster); setValue(form,"operation",state.auditFilters.operation); setValue(form,"result",state.auditFilters.result); setValue(form,"from",localDateTime(state.auditFilters.from)); setValue(form,"to",localDateTime(state.auditFilters.to));
  const close=()=>dialog.close(); dialog.querySelector(".close")?.addEventListener("click",close); dialog.querySelector(".cancel")?.addEventListener("click",close);
  dialog.querySelector(".clear")?.addEventListener("click",()=>{state.auditFilters={principal:"",cluster:"",operation:"",result:"all",from:"",to:""};resetCurrentTablePage();close();void refreshAudit();});
  form.addEventListener("submit",event=>{event.preventDefault();const data=new FormData(form);state.auditFilters={principal:text(data,"principal"),cluster:text(data,"cluster"),operation:text(data,"operation"),result:(text(data,"result")||"all") as "all"|"success"|"failure",from:rfc3339(data,"from"),to:rfc3339(data,"to")};resetCurrentTablePage();close();void refreshAudit();});
  dialog.addEventListener("close",()=>dialog.remove(),{once:true}); dialog.showModal();
}

function text(data:FormData,name:string):string{return String(data.get(name)??"").trim();}
function rfc3339(data:FormData,name:string):string{const value=text(data,name);return value?new Date(value).toISOString():"";}
function localDateTime(value:string):string{if(!value)return "";const date=new Date(value);const local=new Date(date.getTime()-date.getTimezoneOffset()*60000);return local.toISOString().slice(0,16);}
function setValue(form:HTMLFormElement,name:string,value:string):void{const field=form.elements.namedItem(name) as HTMLInputElement|HTMLSelectElement|null;if(field)field.value=value;}
