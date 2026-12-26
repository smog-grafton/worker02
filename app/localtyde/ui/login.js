const form = document.getElementById('login'), problem = document.getElementById('problem');
form.addEventListener('submit', async (event) => {
  event.preventDefault();
  const button = form.querySelector('button');
  button.disabled = true;
  problem.textContent = '';
  try {
    const reply = await fetch('/login', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(Object.fromEntries(new FormData(form))),
    });
    if (reply.ok) return location.replace('/');
    problem.textContent = (await reply.json().catch(() => ({}))).detail || 'Sign-in failed. Try again.';
    form.password.select();
  } catch {
    problem.textContent = 'The worker did not answer. Check your connection and try again.';
  }
  button.disabled = false;
});
