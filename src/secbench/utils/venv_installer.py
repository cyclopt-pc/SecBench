"""
Virtual Environment Management

This module provides utilities for creating and managing Python virtual environments
for isolated script execution during performance analysis.

Classes:
    VenvInstaller: Manages virtual environment creation, dependency installation,
                  and cleanup for Python script benchmarking
"""

import os
import shlex
import venv
import subprocess
import shutil

class VenvInstaller:
    '''
    Class for managing python3 virtual environments,
    and generating commands for python3 scripts using the venv interpreters.
    '''

    def __init__(self) -> None:
        self.venv_dir = None
        self.command = None

    def create_venv(self, main_script, requirements):
        '''
        Creates a new python3 virtual environment with requirements installed.
        Then returns the python3 command for running the input script using
        venv python3 interpreter.

        ...

        Attributes
        ----------
        main_script : str
            Relative main python script path (including the .py extension)
        requirements : str
            The relative path to requirements.txt file
        '''

        success = True
        script = os.path.join(os.getcwd(), main_script)
        requirements_file = os.path.join(os.getcwd(), requirements)

        if not os.path.exists(script):
            err = f'Script file {script} does NOT exist'
            print(err)
            return False, err
        elif not os.path.exists(requirements_file):
            err = f'Requirements file {requirements_file} does NOT exist'
            print(err)
            return False, err

        # Create the virtual environment next to the script (relative or absolute path)
        script_name = os.path.splitext(os.path.basename(script))[0]
        self.venv_dir = os.path.join(os.path.dirname(script), f"venv_{script_name}")

        # Create a virtual environment, if it exists it is first cleared
        venv.create(self.venv_dir, with_pip=True, clear=True)

        # Upgrade pip in the virtual environment
        pip_venv = os.path.join(self.venv_dir, 'bin', 'pip3')
        upgrade_result = subprocess.run(
            [pip_venv, "install", "--upgrade", "pip"],
            capture_output=True,
            text=True,
            check=False
        )

        if upgrade_result.returncode != 0:
            print("Warning: Failed to upgrade pip:")
            print(upgrade_result.stderr)

        # Install dependencies into the virtual environment
        result = subprocess.run(
            [pip_venv, "install", "-r", requirements_file],
            capture_output=True,
            text=True,
            check=False
        )

        if result.returncode != 0:
            print("Error installing requirements:")
            print(result.stderr)
            success = False
            return success, result.stderr
        else:
            print("Requirements installed successfully!.!")

        # Define the command to benchmark
        python3_venv = os.path.join(self.venv_dir, 'bin', 'python3')
        # Quote paths: benchmark_command splits the command like a shell would.
        self.command = f"{shlex.quote(python3_venv)} {shlex.quote(script)}"

        return success, self.command

    def remove_venv(self):
        ''' Removes the created virtual environment '''

        if self.venv_dir is not None:
            shutil.rmtree(self.venv_dir)
            print(f'Removing venv {self.venv_dir}')
