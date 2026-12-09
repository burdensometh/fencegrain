mod options;

use fencegrain::service::{
    exchange, run_console, serve, write_disk_report, write_inspected_page, write_inspected_row,
    write_log_timeline, write_recovery_report, write_repair_plan, write_repair_result,
};
use fencegrain::{Engine, Error, Result};
use options::{Action, InspectSelection, RepairSelection, Usage};
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

fn inspect(root: &Path, selection: InspectSelection, output: &mut impl Write) -> Result<()> {
    fn output_error(source: io::Error) -> Error {
        Error::Io {
            operation: "write inspection result",
            path: Path::new("stdout").to_path_buf(),
            source,
        }
    }

    match selection {
        InspectSelection::Report => {
            let report = Engine::inspect(root)?;
            write_recovery_report(output, &report)
        }
        InspectSelection::Files => {
            let report = Engine::inspect(root)?;
            write_recovery_report(output, &report).map_err(output_error)?;
            write_disk_report(output, &report.disk)
        }
        InspectSelection::Read { tenant, key } => {
            let (report, row) = Engine::inspect_get(root, &tenant, &key)?;
            write_recovery_report(output, &report).map_err(output_error)?;
            write_inspected_row(output, report.recovered_view, row.as_ref())
        }
        InspectSelection::Scan { tenant, prefix, after, limit } => {
            let (report, page) = Engine::inspect_scan(root, &tenant, &prefix, after.as_ref(), limit)?;
            write_recovery_report(output, &report).map_err(output_error)?;
            write_inspected_page(output, &page)
        }
        InspectSelection::Timeline { after, limit } => {
            let (report, page) = Engine::inspect_timeline(root, after, limit)?;
            write_recovery_report(output, &report).map_err(output_error)?;
            write_log_timeline(output, &page)
        }
        InspectSelection::RepairPlan => {
            let (report, plan) = Engine::repair_plan(root)?;
            write_repair_plan(output, &report, &plan)
        }
    }.map_err(output_error)?;
    output.flush().map_err(output_error)
}

fn repair(
    root: &Path,
    selection: RepairSelection,
    output: &mut impl Write,
) -> Result<()> {
    fn output_error(source: io::Error) -> Error {
        Error::Io {
            operation: "write repair result",
            path: Path::new("stdout").to_path_buf(),
            source,
        }
    }

    match selection {
        RepairSelection::Review => {
            let (report, plan) = Engine::repair_plan(root)?;
            write_repair_plan(output, &report, &plan)
        }
        RepairSelection::Confirm(stamp) => {
            let outcome = Engine::repair(root, stamp)?;
            write_repair_result(output, &outcome)
        }
        RepairSelection::Open => {
            let store = Engine::open_after_repair(root, Default::default())?;
            write_recovery_report(output, store.startup_report())
        }
    }
    .map_err(output_error)?;
    output.flush().map_err(output_error)
}

fn execute(action: Action) -> Result<ExitCode> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let result = match action {
        Action::Console {
            root,
            engine,
            strict,
        } => {
            let engine = Arc::new(Engine::open(root, engine)?);
            let counts = run_console(engine, stdin.lock(), stdout.lock())
                .map_err(|source| Error::Io {
                    operation: "run console",
                    path: Path::new("stdio").to_path_buf(),
                    source,
                })?;
            if strict && counts.rejected != 0 {
                return Ok(ExitCode::from(2));
            }
            Ok(())
        }
        Action::Serve { root, engine, server } => {
            server.validate()?;
            let engine = Arc::new(Engine::open(root, engine)?);
            serve(engine, server, stdout.lock())
        }
        Action::Inspect { root, selection } => inspect(&root, selection, &mut stdout.lock()),
        Action::Repair { root, selection } => repair(&root, selection, &mut stdout.lock()),
        Action::Send {
            address,
            timeout,
            strict,
        } => {
            let counts = exchange(address, timeout, stdin.lock(), stdout.lock())?;
            if strict && counts.rejected != 0 {
                return Ok(ExitCode::from(2));
            }
            Ok(())
        }
    };
    result.map(|()| ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let action = match options::parse(std::env::args_os().skip(1)) {
        Ok(Usage::Action(action)) => action,
        Ok(Usage::Help) => {
            print!("{}", options::HELP);
            return ExitCode::SUCCESS;
        }
        Ok(Usage::Version) => {
            println!("fencegrain {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("fencegrain INPUT {error}");
            return ExitCode::from(2);
        }
    };

    match execute(action) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("fencegrain {} {error}", error.code());
            ExitCode::from(1)
        }
    }
}
