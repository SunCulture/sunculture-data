"""Create an editable, story-led deck from reviewed FPD and fixed-horizon results."""
from pathlib import Path
import json,hashlib,math
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from pptx import Presentation
from pptx.util import Inches,Pt
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN,MSO_ANCHOR
import os
ANALYSIS=Path(__file__).resolve().parent
ROOT=Path(os.environ.get('PRESALE_SOURCE_ROOT',str(ANALYSIS.parents[2]/'pre-sale-model-v2')))
SOURCE=ANALYSIS

OUT=ROOT/'deliverables';ASSETS=OUT/'fpd_early_warning_assets'
NAVY='143746';TEAL='008A8A';ORANGE='D77A37';INK='223B47';MUTED='627782';PALE='EDF5F5';WHITE='FFFFFF';RED='B34F41'
prs=Presentation();prs.slide_width=Inches(13.333);prs.slide_height=Inches(7.5)

def color(v):return RGBColor.from_string(v)
def rect(s,x,y,w,h,fill,line=None):
    q=s.shapes.add_shape(MSO_SHAPE.RECTANGLE,Inches(x),Inches(y),Inches(w),Inches(h));q.fill.solid();q.fill.fore_color.rgb=color(fill);q.line.fill.background() if line is None else None
    if line:q.line.color.rgb=color(line)
    return q
def text(s,value,x,y,w,h,size=19,c=INK,bold=False,align=None):
    q=s.shapes.add_textbox(Inches(x),Inches(y),Inches(w),Inches(h));tf=q.text_frame;tf.word_wrap=True;tf.margin_left=0;tf.margin_right=0;tf.margin_top=0;tf.margin_bottom=0
    for i,line in enumerate(str(value).split('\n')):
        p=tf.paragraphs[0] if i==0 else tf.add_paragraph();p.text=line;p.font.name='Arial';p.font.size=Pt(size);p.font.bold=bold;p.font.color.rgb=color(c);p.space_after=Pt(0)
        if align is not None:p.alignment=align
    return q
def slide(title,kicker='FPD • EARLY WARNING',subtitle='',notes=''):
    s=prs.slides.add_slide(prs.slide_layouts[6]);rect(s,0,0,13.333,.12,TEAL)
    text(s,kicker,.5,.3,12,.25,11,TEAL,True);text(s,title,.5,.85,12.25,.9,29,NAVY,True)
    if subtitle:text(s,subtitle,.5,1.72,12.2,.55,15,MUTED)
    text(s,'SunCulture | Source checks: 11 Nov 2026 | Retrospective assessment',.5,7.08,10,.2,9,MUTED)
    text(s,str(len(prs.slides)),12.3,7.06,.5,.25,10,MUTED,align=PP_ALIGN.RIGHT)
    if notes:s.notes_slide.notes_text_frame.text=notes
    return s
def callout(s,value,label,x,y,w=3.85,h=1.45,c=TEAL):
    rect(s,x,y,w,h,PALE);text(s,value,x+.2,y+.12,w-.4,.62,35,c,True);text(s,label,x+.2,y+.82,w-.4,.56,15,INK)
def banner(s,value,y=6.25,fill=NAVY):rect(s,.5,y,12.3,.58,fill);text(s,value,.7,y+.13,11.9,.34,17,WHITE,True)
def table(s,headers,rows,x,y,width,widths=None,rowh=.5,font=15):
    widths=widths or [width/len(headers)]*len(headers)
    tab=s.shapes.add_table(len(rows)+1,len(headers),Inches(x),Inches(y),Inches(width),Inches(rowh*(len(rows)+1))).table
    for i,w in enumerate(widths):tab.columns[i].width=Inches(w)
    for r,values in enumerate([headers]+rows):
        tab.rows[r].height=Inches(rowh)
        for c,value in enumerate(values):
            cell=tab.cell(r,c);cell.text=str(value);cell.fill.solid();cell.fill.fore_color.rgb=color(NAVY if r==0 else PALE if r%2 else WHITE);cell.margin_left=Inches(.1);cell.margin_right=Inches(.08);cell.margin_top=Inches(.06);cell.margin_bottom=Inches(.03);cell.vertical_anchor=MSO_ANCHOR.MIDDLE
            for p in cell.text_frame.paragraphs:
                p.font.name='Arial';p.font.size=Pt(font);p.font.color.rgb=color(WHITE if r==0 else INK);p.font.bold=r==0
    return tab
def barplot(path,values,labels,denoms,title,maxv=None):
    fig,ax=plt.subplots(figsize=(8.6,3.6));fig.patch.set_facecolor('white');ax.set_facecolor('white')
    bars=ax.barh(range(len(values)),np.array(values)*100,color=['#'+TEAL,'#'+MUTED],height=.45)
    for i,(v,d) in enumerate(zip(values,denoms)):ax.text(v*100+.8,i,f'{v:.1%}  |  {d}',va='center',fontsize=13,color='#'+INK)
    ax.set_yticks(range(len(values)),labels,fontsize=14);ax.invert_yaxis();ax.set_xlim(0,maxv or max(values)*100+20);ax.set_xlabel('Recorded repo / write-off within the follow-up window (%)',fontsize=10);ax.set_title(title,loc='left',fontsize=13,pad=20,color='#'+MUTED)
    ax.spines[['top','right','left']].set_visible(False);ax.grid(axis='x',alpha=.15);ax.set_axisbelow(True);ax.tick_params(axis='y',length=0);fig.tight_layout();fig.savefig(path,dpi=200,bbox_inches='tight');plt.close(fig)

def main():
    ASSETS.mkdir(parents=True,exist_ok=True)
    base=max((ROOT/'analysis/outputs').glob('fpd_recovery_warning_*/analysis_manifest.json'),key=lambda p:p.stat().st_mtime).parent;d=base/'fixed_horizons'
    risk=pd.read_csv(d/'risk_by_fixed_horizon.csv');perf=pd.read_csv(d/'warning_performance.csv').set_index('horizon_days');flow=pd.read_csv(d/'cohort_flow.csv').set_index('horizon_days');std=pd.read_csv(d/'cohort_country_standardization.csv').set_index('horizon_days');lead=pd.read_csv(d/'warning_lead_time.csv').set_index('horizon_days')
    notes=lambda extra:extra+'\n\nDefinitions: day-1 landmark = first scheduled due date + 1 calendar day. Follow-up starts after that day, for exactly 180 or 365 days. Positive endpoint = recorded repo/write-off event with a reconciled business date. Historical payment/refund versions are reconstructed from current source data. This is not a prospective deployment validation.'
    s=slide('FPD gives Credit an actionable warning',subtitle='A same-time comparison across the PAYG portfolio • Prepared for Rodgers, Walter and Credit',notes=notes('Lead with the 365-day test. Numbers refer to the classified equal-horizon subset, not all 122,679 accounts.'))
    callout(s,'4.0×','365-day repo/write-off rate\nFPD versus non-FPD',.5,2.55)
    callout(s,'70%','of counted 365-day losses\nwere preceded by FPD',4.65,2.55)
    callout(s,'191 days','median lead time among\nflagged 365-day losses',8.8,2.55)
    text(s,'Useful for early contact and verification.\nFPD alone still misses about 3 in 10 losses within the 365-day test.',.65,4.6,11.8,1.0,24,NAVY,True)
    banner(s,'Historical evidence supports a monitored early-warning pilot, not automatic rejection.')

    s=slide('First, answer the two count questions',subtitle='All PAYG accounts currently repossessed or written off • All company regions • No score cutoff',notes=notes('These current-status counts answer the original question. They are different from the equal-horizon test that follows. Current PAYG universe: 122,679 account records.'))
    table(s,['Current outcome','Accounts','1+ day late','No due-day shortfall','Unresolved'],[['Repossessed','10,595','6,448','3,965','182'],['Written off','2,354','1,102','1,251','1'],['Combined','12,949','7,550 (58.3%)','5,216 (40.3%)','183 (1.4%)']],.5,2.45,12.3,[2.6,1.5,2.7,3.3,2.2],.65,17)
    text(s,'More than half of write-offs had no first-payment shortfall: 1,251 / 2,354 (53.1%).',.65,5.3,11.7,.6,22,NAVY,True)
    banner(s,'A snapshot answers “how many”; equal follow-up answers “how useful was the warning?”')

    s=slide('Give every account the same time to develop a loss',subtitle='Anchor on the first due date, not migrated score timestamps.',notes=notes('Require full window by 11 Nov 2026. Exclude known losses before/on day 1 from future prediction. Uncertain loss dates remain explicit unknowns. No installation gate or score-time gate.'))
    for x,label,small in [(0.65,'First due date','Was the full amount\ncovered by end of day?'),(4.5,'Day 1: warning','FPD = a shortfall\nafter the due day'),(8.5,'Next 365 days','Count dated repo/write-off\nafter the warning')]:
        rect(s,x,2.6,3.7,1.65,PALE);text(s,label,x+.15,2.82,3.4,.45,23,TEAL,True);text(s,small,x+.15,3.35,3.4,.65,17)
    text(s,'→',3.92,3.0,.55,.5,30,TEAL);text(s,'→',7.92,3.0,.55,.5,30,TEAL)
    table(s,['365-day cohort step','Accounts'],[['Usable day-1 signal, reporting population','50,541'],['Enough time for full 365-day follow-up','38,218'],['Loss before/on day 1: excluded from future test','40'],['Uncertain outcome date: retained as unknown','790'],['Analysed with classified outcome','37,388']],.65,4.55,12.0,[9.8,2.2],.36,15)

    for horizon in [365,180]:
        rr=risk[(risk.scope=='All eligible')&risk.horizon_days.eq(horizon)].set_index('signal');pr=perf.loc[horizon]
        image=ASSETS/f'risk_{horizon}.png';barplot(image,[rr.loc['FPD','rate'],rr.loc['Not FPD','rate']],['FPD','Not FPD'],[f"{int(rr.loc['FPD','events']):,} / {int(rr.loc['FPD','known']):,}",f"{int(rr.loc['Not FPD','events']):,} / {int(rr.loc['Not FPD','known']):,}"],f'Same {horizon}-day follow-up after the day-1 warning',55 if horizon==365 else 35)
        s=slide(f'Over {horizon} days, the FPD group has {pr.risk_ratio:.1f}× the recorded loss rate',subtitle='Endpoint: any recorded repo/write-off event after day 1, within the window; current status need not still be loss.',notes=notes(f"{int(flow.loc[horizon,'classified']):,} classified outcomes. {int(flow.loc[horizon,'unknown_outcome_date']):,} uncertain outcome dates remain outside point estimates; bounds shown later."))
        s.shapes.add_picture(str(image),Inches(.55),Inches(2.35),width=Inches(8.3))
        callout(s,f'{pr.capture:.0%}','of counted losses\nflagged by FPD',10.0,2.6,2.8,1.7)
        text(s,f"{int(flow.loc[horizon,'classified']):,} classified accounts | {int(flow.loc[horizon,'unknown_outcome_date']):,} uncertain outcome dates",.7,5.9,11.8,.3,16,MUTED)
        banner(s,'This is a fixed-window historical assessment; the live warning was not preserved prospectively.',y=6.4)

    s=slide('A useful flag still creates a follow-up workload',subtitle='365-day classified population: 37,388 accounts',notes=notes('FPD flags 13,727/37,388 = 36.7% of eligible classified accounts. 4,116/5,882 loss cases flagged = 70.0%. 9,611 flagged accounts had no recorded repo/write-off in the window; these are not automatically “bad customers” or intervention failures.'))
    table(s,['Day-1 status','Loss within 365 days','No recorded loss in window','Total'],[['FPD','4,116','9,611','13,727'],['Not FPD','1,766','21,895','23,661'],['Total','5,882','31,506','37,388']],.5,2.45,12.3,[2.4,3.2,4.2,2.5],.62,18)
    text(s,'Flag about 37 out of every 100 eligible accounts.\nCatch about 70 out of every 100 recorded losses.',.7,5.25,11.7,.8,24,NAVY,True)
    banner(s,'Use FPD to prioritise contact. It is too broad to be a sole decline rule.')

    cases=pd.read_parquet(d/'account_fixed_horizon_analysis.parquet');v=cases[cases.signal.eq('FPD')&cases.outcome_365.eq(1)].copy();delays=(v.event_date-v.landmark).dt.days
    fig,ax=plt.subplots(figsize=(9.5,3.5));ax.hist(delays,bins=[0,30,60,90,120,180,270,365],color='#'+TEAL,edgecolor='white');ax.axvline(delays.median(),color='#'+ORANGE,lw=2);ax.set_xlabel('Days from day-1 warning to recorded loss');ax.set_ylabel('Accounts');ax.spines[['top','right']].set_visible(False);fig.tight_layout();fig.savefig(ASSETS/'warning_lead.png',dpi=200);plt.close(fig)
    s=slide('The warning often leaves time to intervene',subtitle='Only losses strictly after day 1 are counted in the fixed-window results.',notes=notes('Lead time is conditional on being an FPD loss case with a reconciled outcome date inside the window. It is not an estimate of how long all FPD accounts will take to default.'))
    s.shapes.add_picture(str(ASSETS/'warning_lead.png'),Inches(.5),Inches(2.4),width=Inches(8.8))
    callout(s,'191 days','median warning lead\nin the 365-day loss cases',9.6,2.6,3.15,1.7)
    text(s,'The 180-day test has a median lead of 108 days.\nBoth indicate an opportunity for earlier contact.',.7,6.0,11.7,.65,19,NAVY)

    s=slide('The pattern survives checks on country and cohort',subtitle='365-day comparisons; these are robustness checks, not independent holdouts.',notes=notes('Standardized comparison: country × first-due quarter, >=20 FPD and >=20 non-FPD accounts per cell. Weighted peer rates use FPD group distribution. Supported: 13,580/13,727 FPD accounts across 41 cells.'))
    table(s,['Comparison','FPD loss rate','Non-FPD / peer rate'],[['All classified eligible accounts','30.0%','7.5%'],['Kenya only','30.3%','7.5%'],['First due date from 2025','33.2%','8.9%'],['Country + due-quarter matched mix',f"{std.loc[365,'FPD_rate']:.1%}",f"{std.loc[365,'matched_peer_rate']:.1%}"]],.5,2.45,12.3,[7.0,2.65,2.65],.62,18)
    text(s,'Matched-mix support: 13,580 of 13,727 FPD accounts (98.9%).\nThe signal persists after this country/cohort comparison.',.7,5.85,11.6,.75,19,NAVY)

    s=slide('Uncertain dates do not erase the observed separation',subtitle='Keep all 38,178 mature, post-day-1 eligible accounts visible in the 365-day comparison.',notes=notes('Known + unknown denominators: FPD 13,727+433=14,160; non-FPD 23,661+357=24,018. Bounds assume every unknown is either no loss in window or loss in window. Bounds cannot account for entirely unrecorded events or errors in supposedly known dates.'))
    table(s,['Group','Classified','Unknown dates','Point rate','Possible risk range'],[['FPD','13,727','433','30.0%','29.1%–32.1%'],['Not FPD','23,661','357','7.5%','7.4%–8.8%']],.5,2.55,12.3,[2.0,2.2,2.5,2.2,3.4],.8,18)
    text(s,'Even if unknown cases were assigned in the least favourable way,\nthe FPD group would still show the higher recorded risk.',.7,5.0,11.8,1.0,24,NAVY,True)
    banner(s,'The full portfolio is not fully reconciled. These bounds address the identified date unknowns only.')

    s=slide('The pre-sale dashboard is a separate population',subtitle='Keep the frozen 16,716-account cohort apart from the all-PAYG historical analysis.',notes=notes('These are established reporting flags in the original dashboard cohort, using frozen November 9 current statuses and Nov 11 FPD data. Do not combine with the live current-status all-PAYG table.'))
    table(s,['Dashboard current outcome','Accounts','Recorded FPD','Recorded not FPD'],[['Repossession','1,867','1,348','519'],['Write-off','20','17','3'],['Combined','1,887','1,365 (72.3%)','522 (27.7%)']],.5,2.5,12.3,[4.8,2.0,2.75,2.75],.7,18)
    text(s,'The same first-payment question gives a higher capture rate here.\nThat does not replace the all-PAYG result.',.7,5.4,11.6,.9,23,NAVY,True)

    s=slide('Within the dashboard, high scores still need investigation',subtitle='FPD rates by the original score groups; missing outcomes remain explicit.',notes=notes('Same 16,716 accounts and 16,709 customers as the original screenshot. Both sale and recorded score date from Feb 1 2025 through frozen extraction Nov 9 06:23:54 UTC. Score dates have migration limitations and are not used as the temporal anchor.'))
    byscore=pd.read_csv(SOURCE/'output/fpd_same_cohort_by_score.csv');rows=[]
    for r in byscore.to_dict('records'):rows.append([r['Score range'],f"{r['Accounts']:,}",f"{r['FPD']:,}",f"{r['Not FPD']:,}",f"{r['Unavailable']:,}",f"{r['FPD rate']:.1%}"])
    table(s,['Score range','Accounts','FPD','Not FPD','Unavailable','FPD rate*'],rows,.5,2.4,12.3,[2.7,1.8,1.8,1.8,2.1,2.1],.45,16)
    text(s,'*Rate uses classified accounts only. Above 0.50: 323 / 685 = 47.2%.\n27 of the original 712 remain unresolved. No repayment obligation is inferred from lifecycle status.',.7,5.8,11.7,.75,17,MUTED)

    s=slide('High-score FPD is not the same as permanent nonpayment',subtitle='The 323 high-score FPD accounts split into different follow-up needs.',notes=notes('11 Nov first-instalment settlement snapshot. Paid-late average excludes cases still underpaid and review flags. The original 27 unavailable high-score accounts are outside the 323 FPD accounts.'))
    callout(s,'269','eventually paid the\nfirst instalment late',.5,2.6)
    callout(s,'52','still underpaid on\nthe first instalment',4.65,2.6,c=ORANGE)
    callout(s,'2','paid by due day, but\ncarry an FPD flag: review',8.8,2.6,c=RED)
    text(s,'For the 269 paid-late cases: average delay 12.4 days; median 5 days.\nFor the 52 still underpaid: median overdue 402 days at the snapshot.',.7,4.65,11.7,1.1,23,NAVY)
    banner(s,'Record call evidence and confirmed approval exceptions; a high score alone does not prove an override.')

    s=slide('Use day-1 FPD to start a measured Credit pilot',subtitle='An operational follow-up trigger can be tested before changing approval policy.',notes=notes('Suggested pilot, not an existing policy. Credit to decide staffing, contact cadence, escalation criteria and randomized or staggered comparison. Track intervention effort, cure and later loss at common follow-up.'))
    table(s,['Step','Action','What we learn'],[['1 • Day 1','Prioritise FPD accounts for contact','Can we resolve small shortfalls early?'],['2 • Verify','Capture payment obstacle + ability-to-pay evidence','Which signals explain persistence?'],['3 • Follow up','Separate cured FPD from still-underpaid cases','Who needs escalation?'],['4 • Measure','Compare a monitored pilot with a valid control','Does action reduce later loss?']],.5,2.4,12.3,[1.6,5.2,5.5],.72,17)
    banner(s,'Answer to Rodgers: a meaningful early-warning signal to use alongside other evidence.')

    s=slide('What the assessment establishes—and what remains open',kicker='METHOD & INTERPRETATION',subtitle='Retrospective timing and equal exposure checks are complete for the stated subsets.',notes=notes('Do not describe this as a fully reconciled full-portfolio model validation. The source warning is reconstructed retrospectively; source versions can be amended. Source coverage and unknowns remain explicit.'))
    table(s,['Supported by this work','Still required'],[['Same 180/365-day windows after day 1','Preserve the actual day-1 alert prospectively'],['Dated outcomes strictly after the warning','Reconcile conflicting and missing event dates'],['Country/cohort checks + missing-date bounds','Verify original schedule/repayment history'],['FPD captures a meaningful share of later losses','Test intervention benefit and cost']],.5,2.45,12.3,[6.15,6.15],.68,18)
    text(s,'The mart date fields were traced to record creation. We used status business dates,\nexplicit write-off dates and completed repossession evidence instead.\nWhere overlapping sources disagree, the outcome stays unresolved.',.7,5.75,11.7,.9,17,MUTED)

    s=slide('Cohort accounting and source trail',kicker='APPENDIX',subtitle='All exclusions are visible; no source data, dashboard or approval workflow was changed.',notes=notes('Source files and SQL are retained with hashes. Explicit business dates, not event creation timestamps, determine the fixed-horizon outcomes. Current-status losses and any recorded historical losses answer different endpoint questions.'))
    rows=[]
    for h in [180,365]:
        f=flow.loc[h];rows.append([str(h),f"{int(f.usable_day1_signal):,}",f"{int(f.not_yet_full_followup):,}",f"{int(f.loss_before_or_on_day1):,}",f"{int(f.unknown_outcome_date):,}",f"{int(f.classified):,}"])
    table(s,['Window','Usable signal','Not mature','Prior/day-1 loss','Date unknown','Classified'],rows,.5,2.4,12.3,[1.2,2.3,2.0,2.5,2.1,2.3],.68,16)
    text(s,'All PAYG universe: 122,679. Production FPD available: 50,570.\nUsable due-day evidence within that population: 50,541; 29 remain unresolved.\nSources: marts.mart_accounts; production FPD definition; AMT schedules, allocations,\nrefund dates, deletion audit, account-status history, write-off woDate; FMA recovery forms/JSFs.\nProduction FPD SQL revision: f046dc27cd6aa44f93c52c2b1569d2c28149de2a.',.7,4.5,11.8,1.55,17)
    text(s,'Full reproducible method: sunculture-data/analysis_and_insights/04_presale_model',.7,6.55,11.7,.3,13,TEAL)

    deck=OUT/'FPD_Early_Warning_and_PreSale_Review_2026-11-11.pptx';prs.save(deck)
    assert len(prs.slides)==15
    # Position and text presence checks before native rendering.
    for ix,s in enumerate(prs.slides,1):
        for q in s.shapes:
            assert q.left>=0 and q.top>=0 and q.left+q.width<=prs.slide_width+1000 and q.top+q.height<=prs.slide_height+1000,(ix,q.name)
    manifest={'deck':str(deck),'slides':len(prs.slides),'fixed_horizon_data':str(d),'sha256':hashlib.sha256(deck.read_bytes()).hexdigest(),'summary_365':perf.loc[365].to_dict(),'note':'Retrospective fixed-window assessment; current source versions, incomplete outcome dates explicitly accounted for.'}
    (ASSETS/'build_manifest.json').write_text(json.dumps(manifest,indent=2));print(json.dumps(manifest,indent=2))

if __name__=='__main__':main()
